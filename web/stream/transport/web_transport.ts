import { currentTelemetry, VIDEO_FRAME_HEADER_LENGTH } from "../telemetry"
import { Api, apiWebTransportConfig } from "../../api"
import { ApiErrorBody, RelayStats, WebSocketChannel, WebSocketClientboundMessage, WebSocketServerboundMessage, WebTransportConfigResponse } from "../../api_bindings"
import { ClientInputEvent, ControlPacket, ControlPacketConfig, controlPacketDeserialize, controlPacketSerialize, InputBatcher, PacketDirection } from "../../uniffi/moonlight_common_bindings"
import { globalObject } from "../../util"
import { AudioPlayer, TrackAudioPlayer } from "../audio/index"
import { Logger } from "../log"
import { DataPipe } from "../pipeline/pipes"
import { StatValue } from "../stats"
import { createSupportedVideoFormatsBits, getSelectedVideoCodec } from "../video"
import { VideoRenderer, TrackVideoRenderer } from "../video/index"
import { generateControlPacketConfig, IControlStream, Transport, TransportAudioType, TransportConnectData, TransportOptions, TransportShutdown, TransportVideoType, VideoGate } from "./index"

const PING_DATAGRAM_LENGTH = 5
// Pongs append the relay clock (u64 microseconds).
const PONG_DATAGRAM_LENGTH = PING_DATAGRAM_LENGTH + 8
const PING_TIMEOUT_MS = 1000
const MAX_MESSAGE_BYTES = 1 << 20
const MAX_MEDIA_READERS = 64
const MEDIA_READ_TIMEOUT_MS = 2000
const VIDEO_REORDER_WAIT_MS = 120
const decoder = new TextDecoder()
const encoder = new TextEncoder()

export class WebTransportTransport implements Transport {
    readonly implementationName = "web_transport"
    private transport: WebTransport
    private messageStream: WebTransportBidirectionalStream | null = null
    private messageWriter: WritableStreamDefaultWriter<Uint8Array> | null = null
    private logger?: Logger
    private options: TransportOptions | null = null
    private wasConnected = false
    private closedDispatched = false
    private onOpen: Promise<void>
    private pendingWrites: Uint8Array[] = []
    private internalOnConnect: () => void = () => { }
    private onConnected = new Promise<void>(resolve => this.internalOnConnect = resolve)
    private connectData: TransportConnectData | null = null
    private videoPipeline: DataPipe | null = null
    private audioPipeline: DataPipe | null = null
    private relayStats: RelayStats | null = null
    private pingWriter: WritableStreamDefaultWriter<Uint8Array> | null = null
    private nextPingId = 0
    private pendingPings = new Map<number, number>()
    private relayToClientRttMs: number | null = null
    private lastVideoFrame: number | null = null
    private pendingVideo = new Map<number, Uint8Array<ArrayBuffer>>()
    private videoGapSince: number | null = null
    private lastKeyframeRequest: number | null = null

    controlStream: WebTransportControlStream
    onconnect: ((connectData: TransportConnectData) => void) | null = null
    onclose: ((shutdown: TransportShutdown) => void) | null = null

    /// Why the stream couldn't be established, if we know.
    serverError: ApiErrorBody | null = null
    private connectFailure: string | null = null
    get failureReason(): string | null {
        return this.serverError?.message ?? this.connectFailure
    }

    constructor(api: Api, config: WebTransportConfigResponse, logger?: Logger) {
        this.logger = logger
        const apiPath = new URL(api.host_url).pathname
        let url = config.url ?? `https://${location.hostname}:${config.port}${apiPath}/host/stream/web_transport`
        if (config.ticket) {
            url += `?ticket=${encodeURIComponent(config.ticket)}`
        }
        const options: WebTransportOptions = {
            congestionControl: "low-latency",
            ...(config.certificate_hash ? {
                serverCertificateHashes: [{ algorithm: "sha-256" as const, value: hexToArrayBuffer(config.certificate_hash) }]
            } : {}),
        }
        this.transport = new WebTransport(url, options)
        this.controlStream = new WebTransportControlStream(this, generateControlPacketConfig())
        this.onOpen = this.initialize()
        this.transport.closed.then(() => this.close(), () => this.close())
    }

    private async initialize(): Promise<void> {
        try {
            await this.transport.ready
            this.messageStream = await this.transport.createBidirectionalStream()
            const writer = this.messageStream.writable.getWriter()
            this.messageWriter = writer
            if (this.pendingWrites.length > 0) {
                for (const frame of this.pendingWrites) {
                    void writer.write(frame).catch(() => { })
                }
                this.pendingWrites.length = 0
            }
            this.pingWriter = this.transport.datagrams.writable.getWriter()
            void this.readMessages(this.messageStream.readable)
            void this.readUnidirectionalStreams()
            void this.readDatagrams()
        } catch {
            this.connectFailure = "Couldn't connect over WebTransport. Make sure it's turned on in the server config and that UDP traffic to its port isn't blocked."
            await this.close()
        }
    }

    private enqueueFrame(kind: number, bytes: Uint8Array, channel?: number): void {
        const payloadOffset = channel == null ? 5 : 6
        const frame = new Uint8Array(payloadOffset + bytes.length)
        const payloadLength = frame.length - 4
        frame[0] = (payloadLength >>> 24) & 0xff
        frame[1] = (payloadLength >>> 16) & 0xff
        frame[2] = (payloadLength >>> 8) & 0xff
        frame[3] = payloadLength & 0xff
        frame[4] = kind
        if (channel != null) frame[5] = channel
        frame.set(bytes, payloadOffset)
        if (this.messageWriter) {
            void this.messageWriter.write(frame).catch(() => { })
        } else if (!this.closedDispatched) {
            this.pendingWrites.push(frame)
        }
    }

    private writeMessage(message: WebSocketServerboundMessage | WebSocketClientboundMessage): void {
        this.enqueueFrame(0, encoder.encode(JSON.stringify(message)))
    }

    private async readMessages(readable: ReadableStream<Uint8Array>): Promise<void> {
        const reader = readable.getReader()
        const header = new Uint8Array(4)
        const lengthView = new DataView(header.buffer)
        let headerBytes = 0
        let frame: Uint8Array<ArrayBuffer> | null = null
        let frameBytes = 0
        try {
            while (true) {
                const result = await reader.read()
                if (result.done) return
                const chunk = arrayBufferView(result.value)
                let offset = 0
                while (offset < chunk.length) {
                    if (headerBytes < header.length) {
                        const count = Math.min(header.length - headerBytes, chunk.length - offset)
                        header.set(chunk.subarray(offset, offset + count), headerBytes)
                        headerBytes += count
                        offset += count
                        if (headerBytes < header.length) break
                    }
                    const length = lengthView.getUint32(0)
                    if (length < 1 || length > MAX_MESSAGE_BYTES) throw new Error("Invalid WebTransport frame length")
                    if (!frame && chunk.length - offset >= length) {
                        this.dispatchMessageFrame(chunk.subarray(offset, offset + length))
                        offset += length
                        headerBytes = 0
                        continue
                    }
                    frame ??= new Uint8Array(length)
                    const count = Math.min(length - frameBytes, chunk.length - offset)
                    frame.set(chunk.subarray(offset, offset + count), frameBytes)
                    frameBytes += count
                    offset += count
                    if (frameBytes == length) {
                        this.dispatchMessageFrame(frame)
                        frame = null
                        frameBytes = 0
                        headerBytes = 0
                    }
                }
            }
        } catch {
            await this.close()
        } finally {
            reader.releaseLock()
        }
    }

    private dispatchMessageFrame(frame: Uint8Array<ArrayBuffer>): void {
        const kind = frame[0]
        if (kind == 0) {
            this.onMessage(JSON.parse(decoder.decode(frame.subarray(1))) as WebSocketClientboundMessage)
        } else if (kind == 1) {
            this.onBinary(frame.subarray(1))
        } else {
            this.logger?.debug(`received unknown WebTransport frame kind ${kind}`)
        }
    }

    private async readUnidirectionalStreams(): Promise<void> {
        const streams = this.transport.incomingUnidirectionalStreams.getReader()
        const readers = new Map<ReadableStreamDefaultReader<Uint8Array>, number>()
        let accepting = true
        const timer = globalObject().setInterval(() => {
            const now = performance.now()
            for (const [reader, deadline] of readers) {
                if (now >= deadline) {
                    readers.delete(reader)
                    void reader.cancel().catch(() => {})
                }
            }
            if (this.videoGapSince != null && now - this.videoGapSince >= VIDEO_REORDER_WAIT_MS) {
                this.recoverVideo()
            }
        }, 50)
        try {
            while (true) {
                const result = await streams.read()
                if (result.done) return
                if (readers.size >= MAX_MEDIA_READERS) {
                    void result.value.cancel().catch(() => {})
                    continue
                }
                const reader = result.value.getReader()
                readers.set(reader, performance.now() + MEDIA_READ_TIMEOUT_MS)
                const skipVideo = this.videoGate.isPaused
                void this.readMedia(reader, skipVideo).then(data => {
                    if (!readers.delete(reader) || !accepting || !data) return
                    if (data[0] == WebSocketChannel.VIDEO) {
                        this.dispatchVideo(data)
                    } else {
                        this.onBinary(data)
                    }
                }).catch(error => this.logger?.debug(`WebTransport media receive failed: ${error}`)).finally(() => {
                    readers.delete(reader)
                    reader.releaseLock()
                })
            }
        } catch {
            await this.close()
        } finally {
            accepting = false
            globalObject().clearInterval(timer)
            for (const reader of readers.keys()) void reader.cancel().catch(() => {})
            streams.releaseLock()
        }
    }

    private async readMedia(reader: ReadableStreamDefaultReader<Uint8Array>, skipVideo: boolean): Promise<Uint8Array<ArrayBuffer> | null> {
        let first: Uint8Array | null = null
        let rest: Uint8Array[] | null = null
        let length = 0
        while (true) {
            const result = await reader.read()
            if (result.done) break
            if (result.value.length == 0) continue
            if (!first) {
                if ((skipVideo || this.videoGate.isPaused) && result.value[0] == WebSocketChannel.VIDEO) {
                    await reader.cancel()
                    return null
                }
                first = result.value
            } else {
                (rest ??= []).push(result.value)
            }
            length += result.value.length
        }
        if (!first) return null
        if (!rest) return arrayBufferView(first)
        const total = new Uint8Array(length)
        total.set(first)
        let offset = first.length
        for (const chunk of rest) {
            total.set(chunk, offset)
            offset += chunk.length
        }
        return total
    }

    // QUIC streams finish independently. A keyframe can replace the entire
    // backlog. Deltas still have to reach the decoder in frame-index order.
    private dispatchVideo(data: Uint8Array<ArrayBuffer>): void {
        if (this.videoGate.isPaused) return
        if (data.length < 1 + VIDEO_FRAME_HEADER_LENGTH) return
        const keyframe = data[1] != 0
        const index = ((data[6] << 24) | (data[7] << 16) | (data[8] << 8) | data[9]) >>> 0
        const distance = this.lastVideoFrame == null ? 1 : (index - this.lastVideoFrame) >>> 0
        if (distance == 0 || distance >= 0x80000000) return

        if (keyframe) {
            for (const queued of this.pendingVideo.keys()) {
                const ahead = (queued - index) >>> 0
                if (ahead == 0 || ahead >= 0x80000000) this.pendingVideo.delete(queued)
            }
            this.lastKeyframeRequest = null
        } else if (this.lastKeyframeRequest != null) {
            if (performance.now() - this.lastKeyframeRequest >= 500) this.recoverVideo()
            return
        } else if (this.lastVideoFrame == null || distance != 1) {
            if (this.pendingVideo.size >= MAX_MEDIA_READERS) {
                this.recoverVideo()
                return
            }
            this.pendingVideo.set(index, data)
            this.videoGapSince ??= performance.now()
            return
        }

        this.lastVideoFrame = index
        this.onBinary(data, true)
        while (true) {
            const next: number = (this.lastVideoFrame + 1) >>> 0
            const queued = this.pendingVideo.get(next)
            if (!queued) break
            this.pendingVideo.delete(next)
            this.lastVideoFrame = next
            this.onBinary(queued, true)
        }
        if (!this.pendingVideo.size) this.videoGapSince = null
    }

    private recoverVideo(): void {
        this.pendingVideo.clear()
        this.videoGapSince = null
        this.lastKeyframeRequest = performance.now()
        this.controlStream.sendRaw(new ControlPacket.RequestIdr())
    }

    private async readDatagrams(): Promise<void> {
        try {
            const reader = this.transport.datagrams.readable.getReader()
            while (true) {
                const result = await reader.read()
                if (result.done) return
                this.onBinary(arrayBufferView(result.value))
            }
        } catch {
            this.close()
        }
    }

    private onMessage(message: WebSocketClientboundMessage): void {
        if ("Response" in message) {
            const response = message.Response
            this.logger?.debug(`received stream response: ${JSON.stringify(response)}`)
            this.wasConnected = true
            this.connectData = {
                videoType: "data",
                videoSetup: { codec: getSelectedVideoCodec(response.video_codec) ?? "h264", width: this.options?.width ?? 0, height: this.options?.height ?? 0, fps: this.options?.fps ?? 0 },
                audioType: "data",
                audioSetup: { channels: response.audio_channel_count, sampleRate: response.audio_sample_rate, streams: response.audio_coupled_streams, coupledStreams: response.audio_coupled_streams, samplesPerFrame: response.audio_samples_per_frame, mapping: response.audio_mapping },
                capabilities: { touch: true },
                appName: response.app_name ?? "Unknown",
            }
            this.internalOnConnect()
            this.onconnect?.(this.connectData)
        } else if ("Error" in message) {
            this.serverError = message.Error
            this.logger?.debug(message.Error.message, { type: "fatalDescription" })
        } else if ("Stats" in message) {
            if ("RelayStats" in message.Stats) {
                this.relayStats = message.Stats.RelayStats
                currentTelemetry()?.onRelayStats(message.Stats.RelayStats)
            }
        }
    }

    private onBinary(data: Uint8Array<ArrayBuffer>, ownsBuffer = false): void {
        if (data.length == 0) return
        const channel = data[0]
        if (channel == WebSocketChannel.CONTROL) this.controlStream.onRawPacket(data.subarray(1))
        else if (channel == WebSocketChannel.PING) this.onPingDatagram(data)
        else if (channel == WebSocketChannel.VIDEO) {
            if (!this.videoGate.accept(data.subarray(1))) {
                currentTelemetry()?.onFrameGated()
                return
            }
            this.videoPipeline?.submitPacket(data.subarray(1), ownsBuffer)
            if (this.videoPipeline && "pollRequestIdr" in this.videoPipeline && typeof this.videoPipeline.pollRequestIdr == "function" && this.videoPipeline.pollRequestIdr()) {
                this.controlStream.sendRaw(new ControlPacket.RequestIdr())
            }
        } else if (channel == WebSocketChannel.AUDIO) this.audioPipeline?.submitPacket(data.subarray(1))
    }

    async startStream(options: TransportOptions): Promise<void> {
        try {
            await this.onOpen
        } catch {
            return
        }
        this.options = options
        this.writeMessage({
            Request: {
                host_id: options.hostId, app_id: options.appId, width: options.width, height: options.height, fps: options.fps, bitrate: options.bitrate,
                hdr: options.hdr, local_audio_play_mode: options.localAudioPlayMode, supported_codecs: createSupportedVideoFormatsBits(options.supportedCodecs),
                preferred_codecs: options.preferredCodecs ? createSupportedVideoFormatsBits(options.preferredCodecs) : 0,
            }
        })
    }

    private videoGate = new VideoGate()

    setVideoPaused(paused: boolean): void {
        if (paused) {
            this.videoGate.pause()
            this.pendingVideo.clear()
            this.videoGapSince = null
        } else if (this.videoGate.resume()) {
            this.recoverVideo()
        }
    }

    setVideoPipeline(type: "videotrack", pipeline: (TrackVideoRenderer & VideoRenderer)): Promise<void>
    setVideoPipeline(type: "data", pipeline: (DataPipe & VideoRenderer)): Promise<void>
    async setVideoPipeline(type: TransportVideoType, pipeline: unknown): Promise<void> {
        if (type != "data") throw `invalid web transport video pipeline type ${type}`
        this.videoPipeline = pipeline as DataPipe
        if (this.lastVideoFrame != null && !this.videoGate.isPaused) this.recoverVideo()
    }

    setAudioPipeline(type: "audiotrack", pipeline: (TrackAudioPlayer & AudioPlayer)): Promise<void>
    setAudioPipeline(type: "data", pipeline: (DataPipe & AudioPlayer)): Promise<void>
    async setAudioPipeline(type: TransportAudioType, pipeline: unknown): Promise<void> {
        if (type != "data") throw `invalid web transport audio pipeline type ${type}`
        this.audioPipeline = pipeline as DataPipe
    }

    async getStats(): Promise<Record<string, StatValue>> {
        const out: Record<string, StatValue> = {}
        if (this.connectData) {
            out.codec = this.connectData.videoSetup.codec
            out.resolution = `${this.connectData.videoSetup.width}x${this.connectData.videoSetup.height} @ ${this.connectData.videoSetup.fps} fps`
        }
        if (this.relayStats?.host_rtt_ms != null) {
            out.hostToRelayRttMs = this.relayStats.host_rtt_ms
            out.hostToRelayRttVarianceMs = this.relayStats.host_rtt_variance_ms ?? 0
        }
        this.sendPing()
        if (this.relayToClientRttMs != null) out.relayToClientRttMs = this.relayToClientRttMs
        return out
    }

    // Pings are datagrams so the RTT isn't queued behind video on the streams.
    private sendPing(): void {
        if (!this.wasConnected || !this.pingWriter) return
        const now = performance.now()
        for (const [id, sentAt] of this.pendingPings) {
            if (now - sentAt < PING_TIMEOUT_MS) return
            this.pendingPings.delete(id)
        }
        const id = this.nextPingId
        this.nextPingId = (this.nextPingId + 1) >>> 0
        const datagram = new Uint8Array(PING_DATAGRAM_LENGTH)
        datagram[0] = WebSocketChannel.PING
        new DataView(datagram.buffer).setUint32(1, id)
        this.pendingPings.set(id, now)
        this.pingWriter.write(datagram).catch(() => this.pendingPings.delete(id))
    }

    private onPingDatagram(data: Uint8Array<ArrayBuffer>): void {
        if (data.length != PING_DATAGRAM_LENGTH && data.length != PONG_DATAGRAM_LENGTH) return
        const view = new DataView(data.buffer, data.byteOffset, data.length)
        const id = view.getUint32(1)
        const sentAt = this.pendingPings.get(id)
        if (sentAt == null) return
        this.pendingPings.delete(id)
        const now = performance.now()
        this.relayToClientRttMs = now - sentAt
        if (data.length == PONG_DATAGRAM_LENGTH) {
            currentTelemetry()?.clock.onPong(sentAt, now, Number(view.getBigUint64(PING_DATAGRAM_LENGTH)))
        }
    }

    sendControl(packet: ControlPacket, config: ControlPacketConfig): void {
        const raw = controlPacketSerialize(config, packet)
        if (!raw) return
        this.enqueueFrame(1, new Uint8Array(raw), WebSocketChannel.CONTROL)
    }

    async close(): Promise<void> {
        this.pendingWrites.length = 0
        this.controlStream.close()
        this.transport.close()
        if (!this.closedDispatched) {
            this.closedDispatched = true
            this.onclose?.(this.wasConnected ? "failed" : "failednoconnect")
        }
    }
}

class WebTransportControlStream implements IControlStream {
    onreceive: ((packet: ControlPacket) => void) | null = null
    private batcher = new InputBatcher()
    private batchSendTimeout: number | null = null
    private closed = false
    constructor(private transport: WebTransportTransport, private config: ControlPacketConfig) { }
    close(): void {
        this.closed = true
        if (this.batchSendTimeout != null) {
            globalObject().clearTimeout(this.batchSendTimeout)
            this.batchSendTimeout = null
        }
    }
    send(input: ClientInputEvent): void {
        if (this.closed) return
        for (const packet of this.batcher.batchInput(input)) this.sendRaw(packet)
        if (this.batchSendTimeout == null) this.batchSendTimeout = globalObject().setTimeout(this.boundSendBatchedInputs, 1)
    }
    sendRaw(packet: ControlPacket): void {
        if (this.closed) return
        this.transport.sendControl(packet, this.config)
    }
    onRawPacket(packetBuffer: Uint8Array): void {
        const packet = controlPacketDeserialize(this.config, PacketDirection.ClientBound, packetBuffer.slice().buffer)
        if (packet && this.onreceive) this.onreceive(packet)
    }
    private boundSendBatchedInputs = this.sendBatchedInputs.bind(this)
    private sendBatchedInputs(): void {
        this.batchSendTimeout = null
        if (this.closed) return
        for (const packet of this.batcher.removeBatchedInputs()) this.sendRaw(packet)
    }
}

function hexToArrayBuffer(value: string): ArrayBuffer {
    const bytes = new Uint8Array(value.length / 2)
    for (let i = 0; i < bytes.length; i++) bytes[i] = parseInt(value.substring(i * 2, i * 2 + 2), 16)
    return bytes.buffer
}

function arrayBufferView(value: Uint8Array): Uint8Array<ArrayBuffer> {
    return value.buffer instanceof ArrayBuffer ? value as Uint8Array<ArrayBuffer> : new Uint8Array(value)
}
