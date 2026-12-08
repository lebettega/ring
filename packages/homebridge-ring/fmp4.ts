/**
 * Minimal fragmented MP4 helpers for HomeKit Secure Video.
 *
 * ffmpeg writes a fragmented mp4 (`-movflags frag_keyframe+empty_moov`) as a
 * stream of top level boxes: `ftyp` and `moov` once (the initialization
 * segment), then a `moof` + `mdat` pair per fragment. HomeKit wants the
 * initialization segment first, then each fragment on its own.
 */

export interface Mp4Box {
  type: string
  /** The whole box, header included */
  data: Buffer
}

/** Splits a byte stream into top level mp4 boxes */
export class Mp4BoxParser {
  private pending: Buffer = Buffer.alloc(0)

  push(chunk: Buffer): Mp4Box[] {
    this.pending =
      this.pending.length > 0 ? Buffer.concat([this.pending, chunk]) : chunk

    const boxes: Mp4Box[] = []
    let offset = 0

    while (this.pending.length - offset >= 8) {
      let size = this.pending.readUInt32BE(offset),
        headerSize = 8
      const type = this.pending.toString('ascii', offset + 4, offset + 8)

      if (size === 1) {
        // 64 bit "largesize" follows the type
        if (this.pending.length - offset < 16) {
          break
        }
        size = Number(this.pending.readBigUInt64BE(offset + 8))
        headerSize = 16
      } else if (size === 0) {
        // box extends to the end of the stream; never used by ffmpeg here
        break
      }

      if (size < headerSize) {
        throw new Error(`Invalid mp4 box size ${size} for ${type}`)
      }

      if (this.pending.length - offset < size) {
        break
      }

      boxes.push({
        type,
        data: this.pending.subarray(offset, offset + size),
      })
      offset += size
    }

    this.pending = this.pending.subarray(offset)
    return boxes
  }
}

export interface Fmp4Fragment {
  /** moof + mdat */
  data: Buffer
  /** Date.now() when the fragment was complete */
  receivedAt: number
}

/**
 * Groups top level boxes into an initialization segment and fragments.
 * Calls `onInit` once and `onFragment` for each moof + mdat pair.
 */
export class Fmp4Segmenter {
  private readonly parser = new Mp4BoxParser()
  private readonly initBoxes: Buffer[] = []
  private initSegment?: Buffer
  private fragmentBoxes: Buffer[] = []
  private readonly onInit
  private readonly onFragment

  constructor(
    onInit: (init: Buffer) => void,
    onFragment: (fragment: Fmp4Fragment) => void,
  ) {
    this.onInit = onInit
    this.onFragment = onFragment
  }

  push(chunk: Buffer) {
    for (const box of this.parser.push(chunk)) {
      if (!this.initSegment) {
        if (box.type === 'moof') {
          this.initSegment = Buffer.concat(this.initBoxes)
          this.onInit(this.initSegment)
        } else {
          this.initBoxes.push(box.data)
          continue
        }
      }

      if (box.type === 'moof') {
        this.fragmentBoxes = [box.data]
      } else if (this.fragmentBoxes.length > 0) {
        this.fragmentBoxes.push(box.data)

        if (box.type === 'mdat') {
          this.onFragment({
            data: Buffer.concat(this.fragmentBoxes),
            receivedAt: Date.now(),
          })
          this.fragmentBoxes = []
        }
      }
    }
  }
}

function forEachChildBox(
  data: Buffer,
  start: number,
  end: number,
  callback: (type: string, offset: number, size: number) => void,
) {
  let offset = start
  while (offset + 8 <= end) {
    const size = data.readUInt32BE(offset),
      type = data.toString('ascii', offset + 4, offset + 8)

    if (size < 8 || offset + size > end) {
      return
    }

    callback(type, offset, size)
    offset += size
  }
}

/** Reads a traf's track id, decode time and duration, all in track time */
function readTraf(data: Buffer, trafOffset: number, trafSize: number) {
  let trackId: number | undefined,
    defaultSampleDuration = 0,
    duration = 0n,
    tfdtOffset: number | undefined

  forEachChildBox(
    data,
    trafOffset + 8,
    trafOffset + trafSize,
    (type, offset) => {
      // full boxes: size (4), type (4), version (1), flags (3), then fields
      const flags = data.readUInt32BE(offset + 8) & 0xffffff

      if (type === 'tfhd') {
        trackId = data.readUInt32BE(offset + 12)
        // skip base_data_offset and sample_description_index when present
        const durationOffset =
          offset + 16 + (flags & 0x1 ? 8 : 0) + (flags & 0x2 ? 4 : 0)
        if (flags & 0x8) {
          defaultSampleDuration = data.readUInt32BE(durationOffset)
        }
      } else if (type === 'tfdt') {
        tfdtOffset = offset
      } else if (type === 'trun') {
        const sampleCount = data.readUInt32BE(offset + 12)
        if (!(flags & 0x100)) {
          duration += BigInt(sampleCount) * BigInt(defaultSampleDuration)
          return
        }

        // skip data_offset and first_sample_flags when present; each sample
        // then has its duration first, followed by the other fields present
        let sampleOffset =
          offset + 16 + (flags & 0x1 ? 4 : 0) + (flags & 0x4 ? 4 : 0)
        const sampleSize =
          4 +
          (flags & 0x200 ? 4 : 0) +
          (flags & 0x400 ? 4 : 0) +
          (flags & 0x800 ? 4 : 0)
        for (let i = 0; i < sampleCount; i++) {
          duration += BigInt(data.readUInt32BE(sampleOffset))
          sampleOffset += sampleSize
        }
      }
    },
  )

  return { trackId, duration, tfdtOffset }
}

/**
 * Rewrites fragment times so that every recording starts at time zero and
 * runs without gaps, even though its fragments come from a long running
 * ffmpeg process, or from a second one after the camera's call was replaced.
 */
export class FragmentTimeRebaser {
  private readonly firstDecodeTime = new Map<number, bigint>()
  /** Where each track's next fragment starts if the source changes */
  private readonly endTime = new Map<number, bigint>()
  private readonly sourceStartTime = new Map<number, bigint>()
  private sequenceNumber = 1

  /**
   * Call when the following fragments come from a new ffmpeg process. They
   * continue where the previous fragments ended.
   */
  startNewSource() {
    this.firstDecodeTime.clear()
    this.endTime.forEach((time, trackId) =>
      this.sourceStartTime.set(trackId, time),
    )
  }

  /**
   * Returns a copy of `fragment` (moof + mdat) with each track's
   * baseMediaDecodeTime shifted so the first fragment seen per track starts
   * at 0, and with the fragment sequence number restarted at 1.
   */
  rebase(fragment: Buffer) {
    const data = Buffer.from(fragment)

    forEachChildBox(data, 0, data.length, (type, moofOffset, moofSize) => {
      if (type !== 'moof') {
        return
      }

      forEachChildBox(
        data,
        moofOffset + 8,
        moofOffset + moofSize,
        (childType, childOffset, childSize) => {
          if (childType === 'mfhd') {
            // full box: version/flags (4) then sequence_number (4)
            data.writeUInt32BE(this.sequenceNumber++, childOffset + 12)
            return
          }

          if (childType !== 'traf') {
            return
          }

          const { trackId, duration, tfdtOffset } = readTraf(
            data,
            childOffset,
            childSize,
          )
          if (trackId === undefined || tfdtOffset === undefined) {
            return
          }

          const version = data.readUInt8(tfdtOffset + 8),
            timeOffset = tfdtOffset + 12,
            decodeTime =
              version === 1
                ? data.readBigUInt64BE(timeOffset)
                : BigInt(data.readUInt32BE(timeOffset))

          if (!this.firstDecodeTime.has(trackId)) {
            this.firstDecodeTime.set(trackId, decodeTime)
          }

          let rebased =
            decodeTime -
            this.firstDecodeTime.get(trackId)! +
            (this.sourceStartTime.get(trackId) ?? 0n)
          if (rebased < 0n) {
            rebased = 0n
          }
          this.endTime.set(trackId, rebased + duration)

          if (version === 1) {
            data.writeBigUInt64BE(rebased, timeOffset)
          } else {
            data.writeUInt32BE(Number(rebased), timeOffset)
          }
        },
      )
    })

    return data
  }
}
