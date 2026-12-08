import type { RingCamera } from 'ring-client-api'
import type {
  FfmpegOptions,
  StreamingSession,
  TranscodingHandle,
} from 'ring-client-api/streaming/streaming-session'
import { logDebug, logError, logInfo } from 'ring-client-api/util'
import type { Observable, Subscription as SubscriptionType } from 'rxjs'
import {
  BehaviorSubject,
  filter,
  firstValueFrom,
  ReplaySubject,
  Subscription,
  take,
  timeout,
} from 'rxjs'
import type { RtpPacket } from 'werift'
import { readFileSync } from 'node:fs'

/**
 * UDP receive buffer requested for each ffmpeg that reads a Ring call. A key
 * frame arrives as a burst of a few hundred packets, and a busy ffmpeg (on a
 * Raspberry Pi, for example) cannot always read them as fast as they come.
 * Packets that overflow the buffer are lost for good, which leaves the bottom
 * of the picture smeared or green until the next key frame.
 */
export const udpReceiveBufferBytes = 4 * 1024 * 1024

let checkedUdpBufferLimit = false

/**
 * Linux silently caps the buffer at net.core.rmem_max, which is only 208 KB
 * by default. Returns how to raise a limit that is too low.
 */
export function udpBufferLimitWarning(limit: number) {
  if (!(limit > 0) || limit >= udpReceiveBufferBytes) {
    return undefined
  }

  return `Linux limits UDP receive buffers to ${Math.round(
    limit / 1024,
  )} KB (net.core.rmem_max), which can leave parts of camera recordings and snapshots green or smeared on a busy server. To raise it, run: echo 'net.core.rmem_max=${udpReceiveBufferBytes}' | sudo tee /etc/sysctl.d/99-homebridge-ring.conf && sudo sysctl --system`
}

/** Logs `udpBufferLimitWarning` for this system, once */
export function warnIfUdpBufferLimited() {
  if (checkedUdpBufferLimit) {
    return
  }
  checkedUdpBufferLimit = true

  try {
    const warning = udpBufferLimitWarning(
      Number(readFileSync('/proc/sys/net/core/rmem_max', 'utf8').trim()),
    )
    if (warning) {
      logInfo(warning)
    }
  } catch {
    // not Linux, or not readable
  }
}

/**
 * One consumer's view of a Ring live call. A lease either owns its call
 * (an on-demand live view) or shares a call that a PersistentLiveStream keeps
 * open. Stopping a shared lease never ends the shared call.
 */
export class StreamLease {
  private readonly subscriptions = new Subscription()
  readonly onCallEnded = new ReplaySubject<void>(1)
  readonly onVideoRtp: Observable<RtpPacket>
  readonly onAudioRtp: Observable<RtpPacket>
  readonly session
  readonly ownsSession
  private transcodings: TranscodingHandle[] = []
  private ended = false

  constructor(session: StreamingSession, ownsSession: boolean) {
    this.session = session
    this.ownsSession = ownsSession
    this.onVideoRtp = session.onVideoRtp
    this.onAudioRtp = session.onAudioRtp

    this.addSubscriptions(
      session.onCallEnded.pipe(take(1)).subscribe(() => this.stop()),
    )
  }

  addSubscriptions(...subscriptions: SubscriptionType[]) {
    subscriptions.forEach((subscription) =>
      this.subscriptions.add(subscription),
    )
  }

  async startTranscoding(ffmpegOptions: FfmpegOptions) {
    const handle = await this.session.startTranscoding({
      ...ffmpegOptions,
      input: [
        '-buffer_size',
        udpReceiveBufferBytes,
        ...(ffmpegOptions.input ?? []),
      ],
      // A shared call outlives this lease's ffmpeg processes
      endCallOnExit: this.ownsSession,
    })

    if (handle) {
      if (this.ended) {
        handle.stop()
      } else {
        this.transcodings.push(handle)
      }
    }

    return handle
  }

  activateCameraSpeaker() {
    this.session.activateCameraSpeaker()
  }

  sendAudioPacket(rtp: RtpPacket) {
    if (!this.ended) {
      this.session.sendAudioPacket(rtp)
    }
  }

  requestKeyFrame() {
    this.session.requestKeyFrame()
  }

  get hasEnded() {
    return this.ended
  }

  stop() {
    if (this.ended) {
      return
    }
    this.ended = true

    this.transcodings.forEach((handle) => handle.stop())
    this.transcodings = []
    this.subscriptions.unsubscribe()

    if (this.ownsSession) {
      this.session.stop()
    }

    this.onCallEnded.next()
  }
}

const minReconnectDelayMs = 2000,
  maxReconnectDelayMs = 60000,
  // a call that stays up this long resets the reconnect backoff
  stableCallMs = 60000

/**
 * Keeps a Ring live call open for as long as at least one consumer wants it,
 * reconnecting when Ring or the network drops the call. Only use this with
 * cameras on wired power: a continuous stream drains a battery quickly.
 */
export class PersistentLiveStream {
  private readonly camera
  private readonly consumers = new Set<string>()
  private readonly currentSession = new BehaviorSubject<
    StreamingSession | undefined
  >(undefined)
  private reconnectDelayMs = minReconnectDelayMs
  private reconnectTimer?: ReturnType<typeof setTimeout>
  private connecting = false

  constructor(camera: RingCamera) {
    this.camera = camera
  }

  /**
   * Emits the open call, including calls opened after a reconnect, and
   * undefined while no call is open. Replays the current value on subscribe.
   */
  get onSessionChange(): Observable<StreamingSession | undefined> {
    return this.currentSession.asObservable()
  }

  get session() {
    return this.currentSession.value
  }

  get isWanted() {
    return this.consumers.size > 0
  }

  /** Declare that `consumer` wants the stream open */
  acquire(consumer: string) {
    const wasWanted = this.isWanted
    this.consumers.add(consumer)

    if (!wasWanted) {
      logInfo(`Starting always-on stream for ${this.camera.name}`)
      this.reconnectDelayMs = minReconnectDelayMs
      this.connect()
    }
  }

  /** Declare that `consumer` no longer needs the stream */
  release(consumer: string) {
    if (!this.consumers.delete(consumer) || this.isWanted) {
      return
    }

    logInfo(`Stopping always-on stream for ${this.camera.name}`)
    clearTimeout(this.reconnectTimer)
    this.reconnectTimer = undefined
    const session = this.session
    this.currentSession.next(undefined)
    session?.stop()
  }

  /**
   * Returns a shared lease on the open call, waiting up to `waitMs` for one to
   * connect. Returns undefined if no call is open in time.
   */
  async lease(waitMs: number) {
    if (!this.isWanted) {
      return undefined
    }

    try {
      const session = await firstValueFrom(
        this.currentSession.pipe(
          filter((s): s is StreamingSession => Boolean(s)),
          timeout(waitMs),
        ),
      )
      return new StreamLease(session, false)
    } catch {
      return undefined
    }
  }

  private connect() {
    if (this.connecting || !this.isWanted || this.session) {
      return
    }
    this.connecting = true

    const start = Date.now()
    this.camera
      .startLiveCall()
      .then((session) => {
        this.connecting = false

        if (!this.isWanted) {
          session.stop()
          return
        }

        logDebug(
          `Always-on stream connected for ${this.camera.name} (${
            (Date.now() - start) / 1000
          }s)`,
        )
        this.currentSession.next(session)

        session.onCallEnded.pipe(take(1)).subscribe(() => {
          if (this.currentSession.value === session) {
            this.currentSession.next(undefined)
          }

          if (Date.now() - start > stableCallMs) {
            this.reconnectDelayMs = minReconnectDelayMs
          }

          this.scheduleReconnect('call ended')
        })
      })
      .catch((e: unknown) => {
        this.connecting = false
        logError(`Always-on stream failed to start for ${this.camera.name}`)
        logError(e)
        this.scheduleReconnect('call failed to start')
      })
  }

  private scheduleReconnect(reason: string) {
    if (!this.isWanted || this.reconnectTimer) {
      return
    }

    const delayMs = this.reconnectDelayMs
    this.reconnectDelayMs = Math.min(delayMs * 2, maxReconnectDelayMs)

    logDebug(
      `Always-on stream for ${this.camera.name}: ${reason}, reconnecting in ${
        delayMs / 1000
      }s`,
    )
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined
      this.connect()
    }, delayMs)
  }
}

/**
 * Takes a JPEG from an open call by decoding its next key frame. Much faster
 * than asking Ring for a snapshot, and works for cameras whose Ring snapshots
 * fail while they stream.
 */
export async function captureSnapshot(
  session: StreamingSession,
  timeoutMs = 8000,
) {
  const lease = new StreamLease(session, false),
    chunks: Buffer[] = []

  try {
    const handle = await lease.startTranscoding({
      audio: ['-an'],
      video: ['-frames:v', '1', '-c:v', 'mjpeg', '-q:v', '3'],
      output: ['-f', 'image2', 'pipe:1'],
      stdoutCallback: (data) => chunks.push(data),
    })

    if (!handle) {
      throw new Error('The call ended before a snapshot was taken')
    }

    await firstValueFrom(handle.onExit.pipe(timeout(timeoutMs)))
  } finally {
    lease.stop()
  }

  const snapshot = Buffer.concat(chunks)
  if (snapshot.length === 0) {
    throw new Error('No image in the stream')
  }
  return snapshot
}
