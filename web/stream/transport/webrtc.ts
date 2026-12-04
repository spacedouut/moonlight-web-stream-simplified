import { currentTelemetry } from "../telemetry"
import { Api, fetchApi, WebRTCAnswer } from "../../api"
import { RelayStats, StreamKeys, WebSocketClientboundMessage } from "../../api_bindings"
import { ActiveGamepads, ClientInputEvent, ClientInputEvent_Tags, ControlPacket, ControlPacketConfig, controlPacketDeserialize, controlPacketSerialize, KeyAction, keyStatesCanStore, keyStatesEmpty, keyStatesSetPressed, MouseButton, MouseButtonAction, PacketDirection, VideoFormats, WebRtcSessionAnswer, webrtcSessionAnswerParse, WebRtcSessionOffer, webrtcSessionOfferApply } from "../../uniffi/moonlight_common_bindings"
import { globalObject, wait } from "../../util"
import { AudioPlayer, TrackAudioPlayer } from "../audio/index"
import { I16_MAX, U16_MAX, U8_MAX } from "../buffer"
import { createControllerPacketBitflags } from "../gamepad"
import { Logger } from "../log"
import { DataPipe } from "../pipeline/pipes"
import { StatValue } from "../stats"
import { TrackVideoRenderer, VideoRenderer } from "../video/index"
import { generateControlPacketConfig, IControlStream, Transport, TransportAudioType, TransportConnectData, TransportOptions, TransportShutdown, TransportVideoType } from "./index"

// Grace period bounds for a persistent "disconnected" state. A one-way path
// failure can keep ICE consent checks alive on the working leg while media is
// dead, so the peer may sit at "disconnected" forever without reaching "failed".
const DISCONNECTED_GRACE_MIN_SEC = 1
const DISCONNECTED_GRACE_MAX_SEC = 15

// A wedged decoder leaves the transport fully alive — RTP packets still arrive
// while framesDecoded stays frozen and the receiver PLI-storms. That state
// recovers only by renegotiating, so poll the inbound stats and treat a stream
// that keeps receiving packets without decoding any as a disconnect.
const STALL_CHECK_INTERVAL_MS = 1000
const DECODE_STALL_TIMEOUT_TICKS = 5
// The first frame needs a keyframe and decoder setup, which can take several
// seconds on slow clients, so allow longer before the first frame is decoded.
const FIRST_FRAME_TIMEOUT_TICKS = 15
const KEY_STATE_REPEAT_MS = 250
const KEY_STATE_HEARTBEAT_MS = 50

export class WebRTCTransport implements Transport {

    readonly implementationName: string = "webrtc"

    readonly controlStream
    onconnect: ((connectData: TransportConnectData) => void) | null = null
    onclose: ((shutdown: TransportShutdown) => void) | null = null

    private logger?: Logger

    private api: Api

    private peer: RTCPeerConnection
    private location: string | null = null

    private disconnectGraceMs: number

    constructor(api: Api, configuration: RTCConfiguration, disconnectTimeoutSec: number, logger?: Logger) {
        this.logger = logger
        this.disconnectGraceMs = Math.min(Math.max(disconnectTimeoutSec, DISCONNECTED_GRACE_MIN_SEC), DISCONNECTED_GRACE_MAX_SEC) * 1000

        this.api = api

        // Create peer
        this.peer = new RTCPeerConnection(configuration)
        this.controlStream = new WebRtcControlStream(this.peer)

        this.logger?.debug(`Using ice servers ${JSON.stringify(configuration.iceServers?.flatMap(server => server.urls))}`)

        // Set Event Listeners
        this.peer.addEventListener("connectionstatechange", this.onStateChange.bind(this))
        this.peer.addEventListener("datachannel", this.onDataChannel.bind(this))
        this.peer.addEventListener("track", this.onTrack.bind(this))

        // Ice Gathering
        this.peer.addEventListener("icecandidate", this.onIceCandidate.bind(this))

        // Add Media
        this.peer.addTransceiver("video", { direction: "recvonly" })
        this.peer.addTransceiver("audio", { direction: "recvonly" })

        // Dummy data channel required so that the answerer knows we accept data channels
        this.peer.createDataChannel("dummy")
    }

    private sdpOfferOptions: WebRtcSessionOffer | null = null
    private sdpAnswer: WebRtcSessionAnswer | null = null

    async createOffer(options: TransportOptions): Promise<string> {
        this.logger?.debug("Creating webrtc offer")

        let offer = await this.peer.createOffer()
        if (offer.type != "offer") {
            throw `WHEP offer is of type ${offer.type}`
        }

        this.logger?.debug("Setting webrtc local description")
        await this.peer.setLocalDescription(offer)

        const gatheringComplete = new Promise<void>(resolve => {
            const onGatheringStateChange = () => {
                if (this.peer.iceGatheringState == "complete") {
                    this.peer.removeEventListener("icegatheringstatechange", onGatheringStateChange)
                    resolve()
                }
            }

            this.peer.addEventListener("icegatheringstatechange", onGatheringStateChange)
            onGatheringStateChange()
        })
        await Promise.race([gatheringComplete, wait(300)])

        // Insert custom options
        this.sdpOfferOptions = {
            ...options
        }
        const localDescription = this.peer.localDescription!
        this.pendingIceCandidates = []
        const sdp = webrtcSessionOfferApply(localDescription.sdp ?? "", this.sdpOfferOptions)

        this.logger?.debug(`successfully generated webrtc sdp with options ${JSON.stringify(this.sdpOfferOptions)}`)
        console.debug("Client Sdp", sdp)

        return sdp
    }
    async setAnswer(response: WebRTCAnswer): Promise<void> {
        console.debug("server sdp", JSON.stringify(response))

        this.logger?.debug(`received whep response with location "${response.location}"`)
        // Print ice candidates
        for (const line of response.answerSdp.split("\r\n")) {
            if (line.startsWith("a=candidate")) {
                this.logger?.debug(`received remote ice candidate ${line.substring(2)}`)
            }
        }

        this.location = response.location
        this.flushIceCandidates()

        this.sdpAnswer = webrtcSessionAnswerParse(response.answerSdp)
        this.logger?.debug(`Server responded with extensions ${JSON.stringify(this.sdpAnswer)}`)

        await this.peer.setRemoteDescription({
            type: "answer",
            sdp: response.answerSdp,
        })
    }

    private connectData: TransportConnectData | null = null
    private async generateConnectData(): Promise<TransportConnectData> {
        if (this.connectData) {
            return this.connectData
        }

        if (!this.videoStream || !this.audioStream) {
            throw `WebRTC WHEP response didn't contain a video and audio stream! Video: ${this.videoStream != null}, Audio: ${this.audioStream != null}`
        }
        const codec = await this.findOutCodec()

        const audioSettings = this.audioStream.getSettings()

        this.connectData = {
            capabilities: {
                touch: false
            },
            videoType: "videotrack",
            videoSetup: {
                // Assume the requested parameters are correct
                width: this.sdpOfferOptions?.width ?? -1,
                height: this.sdpOfferOptions?.height ?? -1,
                fps: this.sdpOfferOptions?.fps ?? -1,
                codec,
            },
            audioType: "audiotrack",
            audioSetup: {
                channels: audioSettings.channelCount ?? 2,
                sampleRate: audioSettings.sampleRate ?? 48000,
                // TODO
                streams: 0,
                coupledStreams: 0,
                samplesPerFrame: 0,
                mapping: []
            },
            appName: this.sdpAnswer?.appName ?? "Unknown"
        }
        return this.connectData
    }

    private wasConnected = false
    private disconnectTimer: number | null = null
    private cancelDisconnectTimer() {
        if (this.disconnectTimer != null) {
            globalObject().clearTimeout(this.disconnectTimer)
            this.disconnectTimer = null
        }
    }

    private stallCheckInterval: number | null = null
    private lastStallPacketsReceived = 0
    private lastStallFramesDecoded = 0
    private stallTicks = 0
    private stopStallWatchdog() {
        if (this.stallCheckInterval != null) {
            globalObject().clearInterval(this.stallCheckInterval)
            this.stallCheckInterval = null
        }
        this.stallTicks = 0
        this.lastStallPacketsReceived = 0
        this.lastStallFramesDecoded = 0
    }
    private async checkDecodeStall() {
        if (this.closed || this.peer.connectionState != "connected") {
            return
        }

        try {
            let packetsReceived = 0
            let framesDecoded = 0
            const stats = await this.peer.getStats()
            for (const [, stat] of stats) {
                if (stat.type == "inbound-rtp" && (stat.kind == "video" || stat.mediaType == "video")) {
                    packetsReceived = Math.max(packetsReceived, stat.packetsReceived ?? 0)
                    framesDecoded = Math.max(framesDecoded, stat.framesDecoded ?? 0)
                }
            }

            // Only a stream that is still receiving packets is a dead decoder;
            // no packets at all is a legitimate quiet period, and a hidden tab
            // legitimately stops decoding.
            const hidden = typeof document != "undefined" && document.visibilityState != "visible"
            if (hidden) {
                this.stallTicks = 0
            } else if (packetsReceived > this.lastStallPacketsReceived && framesDecoded <= this.lastStallFramesDecoded) {
                this.stallTicks++
                const timeoutTicks = framesDecoded == 0 ? FIRST_FRAME_TIMEOUT_TICKS : DECODE_STALL_TIMEOUT_TICKS
                if (this.stallTicks >= timeoutTicks) {
                    this.logger?.debug("video decode stalled while packets kept arriving, reconnecting")
                    this.stopStallWatchdog()
                    this.onclose?.("disconnect")
                    return
                }
            } else {
                this.stallTicks = 0
            }

            this.lastStallPacketsReceived = packetsReceived
            this.lastStallFramesDecoded = framesDecoded
        } catch (e) {
            this.logger?.debug(`decode stall check failed: ${e}`)
        }
    }
    private startStallWatchdog() {
        if (this.stallCheckInterval == null) {
            this.lastStallPacketsReceived = 0
            this.lastStallFramesDecoded = 0
            this.stallTicks = 0
            this.stallCheckInterval = globalObject().setInterval(() => {
                this.checkDecodeStall()
            }, STALL_CHECK_INTERVAL_MS)
        }
    }

    private onStateChange() {
        if (this.peer.connectionState == "connected") {
            this.cancelDisconnectTimer()
            this.wasConnected = true
            this.startStallWatchdog()

            this.generateConnectData().then(connectData => {
                if (this.onconnect) {
                    this.onconnect(connectData)
                }
            }).catch(e => {
                this.logger?.debug(`failed to generate connect data: ${e}`)
                this.close()
            })
        } else if (this.peer.connectionState == "disconnected") {
            if (this.wasConnected && this.disconnectTimer == null) {
                this.disconnectTimer = globalObject().setTimeout(() => {
                    this.disconnectTimer = null
                    if (this.peer.connectionState == "disconnected") {
                        this.onclose?.("disconnect")
                    }
                }, this.disconnectGraceMs)
            }
        } else if (this.peer.connectionState == "failed" || this.peer.connectionState == "closed") {
            this.cancelDisconnectTimer()

            const shutdown = this.wasConnected ? "failed" : "failednoconnect"

            if (this.onclose) {
                this.onclose(shutdown)
            }
        }
    }

    // -- Trickle Ice
    private pendingIceCandidates: Array<string> = []
    private iceFlushChain: Promise<void> = Promise.resolve()
    private iceRetryTimer: number | null = null
    private onIceCandidate(event: RTCPeerConnectionIceEvent) {
        if (!event.candidate) {
            // Ice Gathering finished
            this.logger?.debug("ice gathering finished")
            return
        }

        const candidate = event.candidate.toJSON().candidate
        if (candidate) {
            this.pendingIceCandidates.push(candidate)
            this.flushIceCandidates()
        }
    }

    private flushIceCandidates() {
        if (!this.location || this.pendingIceCandidates.length == 0) {
            return
        }

        const location = this.location
        const candidates = this.pendingIceCandidates.splice(0)
        const trickleIceSdpFrag = candidates.map(x => `a=${x}`).join("\r\n")

        for (const candidate of candidates) {
            this.logger?.debug(`sending ice candidate: ${candidate}`)
        }

        this.iceFlushChain = this.iceFlushChain.then(async () => {
            try {
                await fetchApi(this.api, location, "PATCH", {
                    noUrlModify: true,
                    trickleIceSdpFrag,
                    response: "ignore",
                })
            } catch (e) {
                this.logger?.debug(`failed to PATCH ice candidates: ${e}`)
                this.pendingIceCandidates.unshift(...candidates)
                if (this.peer.connectionState != "closed" && this.peer.connectionState != "failed"
                    && this.iceRetryTimer == null
                ) {
                    this.iceRetryTimer = globalObject().setTimeout(() => {
                        this.iceRetryTimer = null
                        this.flushIceCandidates()
                    }, 1000)
                }
            }
        })
    }

    // -- Control Stream / Media
    private onDataChannel(event: RTCDataChannelEvent) {
        const channel = event.channel

        this.logger?.debug(`received data channel with label: ${channel.label}`)

        if (channel.label == "moonlight.control") {
            const config = generateControlPacketConfig()

            this.controlStream.setChannel(channel, config)
        }
        if (channel.label == "moonlight.stats") {
            channel.addEventListener("message", this.onStatsChannelMessage.bind(this))
        }
    }

    private onTrack(event: RTCTrackEvent) {
        event.receiver.jitterBufferTarget = 0
        if ("playoutDelayHint" in event.receiver) {
            event.receiver.playoutDelayHint = 0
        }
        const track = event.track

        this.logger?.debug(`received track with label: ${track.label}, kind: ${track.kind}`)

        if (track.kind == "video") {
            track.contentHint = "motion"

            this.videoStream = track
        } else if (track.kind == "audio") {
            this.audioStream = track
        }
    }

    // Video
    private videoStream: MediaStreamTrack | null = null

    setVideoPaused(_paused: boolean): void {
        // Video arrives as a MediaStreamTrack; the browser already handles hidden tabs.
    }

    setVideoPipeline(type: "videotrack", pipeline: (TrackVideoRenderer & VideoRenderer)): Promise<void>;
    setVideoPipeline(type: "data", pipeline: (DataPipe & VideoRenderer)): Promise<void>;
    async setVideoPipeline(type: TransportVideoType, pipeline: unknown): Promise<void> {
        if (!this.videoStream || !this.connectData) {
            throw "the stream must be connected!"
        }

        if (type == "videotrack") {
            const trackPipeline = pipeline as (TrackVideoRenderer & VideoRenderer)

            trackPipeline.setTrack(this.videoStream)
        } else if (type == "data") {
            throw "unimplemented"
        }
    }

    // Audio
    private audioStream: MediaStreamTrack | null = null

    setAudioPipeline(type: "audiotrack", pipeline: (TrackAudioPlayer & AudioPlayer)): Promise<void>
    setAudioPipeline(type: "data", pipeline: (DataPipe & AudioPlayer)): Promise<void>
    async setAudioPipeline(type: TransportAudioType, pipeline: AudioPlayer): Promise<void> {
        if (!this.audioStream || !this.connectData) {
            throw "the stream must be connected!"
        }

        if (type == "audiotrack") {
            const trackPipeline = pipeline as (TrackAudioPlayer & AudioPlayer)

            trackPipeline.setTrack(this.audioStream)
        } else if (type == "data") {
            throw "unimplemented"
        }
    }

    private closed = false
    async close(): Promise<void> {
        if (this.closed) {
            return
        }
        this.closed = true

        this.cancelDisconnectTimer()
        this.stopStallWatchdog()

        if (this.iceRetryTimer != null) {
            globalObject().clearTimeout(this.iceRetryTimer)
            this.iceRetryTimer = null
        }

        // Close the peer
        this.controlStream.close()
        this.peer.close()

        // Delete our current session on the server
        if (this.location) {
            try {
                await fetchApi(this.api, this.location, "DELETE", {
                    keepalive: true,
                    noUrlModify: true,
                    response: "ignore",
                })
            } catch (e) {
                console.debug("failed to DELETE webrtc session", e)
            }
        }
    }

    private async findOutCodec(): Promise<keyof VideoFormats> {
        const codecFromMimeType = (mimeType: string | undefined): keyof VideoFormats | undefined => {
            switch (mimeType?.toLowerCase()) {
                case "video/h264":
                    return "h264"
                case "video/h265":
                    return "h265"
                case "video/av1":
                    return "av1Main8"
            }
            return undefined
        }

        const receiver = this.peer.getReceivers().find(receiver => receiver.track.kind == "video")
        for (const codec of receiver?.getParameters().codecs ?? []) {
            const receiverCodec = codecFromMimeType(codec.mimeType)
            if (receiverCodec) {
                return receiverCodec
            }
        }

        const stats = await this.peer.getStats()
        let inboundCodecId: string | undefined
        for (const [_key, value] of stats) {
            if ("type" in value && "kind" in value
                && value.type == "inbound-rtp" && value.kind == "video"
            ) {
                inboundCodecId = value.codecId
                break
            }
        }

        if (inboundCodecId) {
            const codec = stats.get(inboundCodecId)
            if (codec && "type" in codec && codec.type == "codec" && "mimeType" in codec) {
                const statsCodec = codecFromMimeType(codec.mimeType)
                if (statsCodec) {
                    return statsCodec
                }
            }
        }

        this.logger?.debug("failed to determine codec from receiver or stats, assuming h264")
        return "h264"
    }

    async getDebugInfo(): Promise<Record<string, unknown>> {
        const report = await this.peer.getStats()

        return {
            connectionState: this.peer.connectionState,
            iceConnectionState: this.peer.iceConnectionState,
            iceGatheringState: this.peer.iceGatheringState,
            signalingState: this.peer.signalingState,
            localDescription: this.peer.localDescription?.sdp ?? null,
            remoteDescription: this.peer.remoteDescription?.sdp ?? null,
            rtcStats: Array.from(report.values()),
        }
    }

    private lastInbound: Record<string, number> = {}
    private lastStatsAt: number | null = null
    private relayStats: RelayStats | null = null

    // Deltas of cumulative RTC counters since the previous getStats() call.
    private delta(key: string, value: unknown): number | null {
        if (typeof value != "number") {
            return null
        }
        const last = this.lastInbound[key]
        this.lastInbound[key] = value
        return last == null ? null : value - last
    }

    async getStats(): Promise<Record<string, StatValue>> {
        const out: Record<string, StatValue> = {}

        const stats = await this.peer.getStats()
        const now = performance.now()
        const intervalS = this.lastStatsAt == null ? null : (now - this.lastStatsAt) / 1000
        this.lastStatsAt = now

        let selectedPairId: string | null = null
        for (const [_key, value] of stats) {
            if (value.type == "transport" && typeof value.selectedCandidatePairId == "string") {
                selectedPairId = value.selectedCandidatePairId
            }
        }

        for (const [_key, value] of stats) {
            if (value.type == "inbound-rtp" && value.kind == "video") {
                out.resolution = `${value.frameWidth}x${value.frameHeight}`
                out.currentFps = value.framesPerSecond

                out.framesReceived = value.framesReceived
                out.framesDecoded = value.framesDecoded
                out.framesDropped = value.framesDropped
                out.keyFramesDecoded = value.keyFramesDecoded
                out.freezeCount = value.freezeCount
                out.totalFreezesDurationMs = (value.totalFreezesDuration ?? 0) * 1000
                out.pauseCount = value.pauseCount

                out.packetsLost = value.packetsLost
                out.packetsReceived = value.packetsReceived
                out.jitterMs = (value.jitter ?? 0) * 1000

                out.nackCount = value.nackCount
                out.pliCount = value.pliCount
                out.firCount = value.firCount

                if (value.decoderImplementation) out.decoderImplementation = value.decoderImplementation
                if (value.powerEfficientDecoder != null) out.powerEfficientDecoder = `${value.powerEfficientDecoder}`

                const decoded = this.delta("framesDecoded", value.framesDecoded)
                const decodeTime = this.delta("totalDecodeTime", value.totalDecodeTime)
                const processing = this.delta("totalProcessingDelay", value.totalProcessingDelay)
                const assembly = this.delta("totalAssemblyTime", value.totalAssemblyTime)
                const assembled = this.delta("framesAssembledFromMultiplePackets", value.framesAssembledFromMultiplePackets)
                const jitterDelay = this.delta("jitterBufferDelay", value.jitterBufferDelay)
                const jitterEmitted = this.delta("jitterBufferEmittedCount", value.jitterBufferEmittedCount)
                const jitterTarget = this.delta("jitterBufferTargetDelay", value.jitterBufferTargetDelay)
                const bytes = this.delta("bytesReceived", value.bytesReceived)
                const lost = this.delta("packetsLost", value.packetsLost)
                const received = this.delta("packetsReceived", value.packetsReceived)

                if (decoded && decodeTime != null) out.decodeTimePerFrameMs = decodeTime / decoded * 1000
                if (decoded && processing != null) out.processingDelayPerFrameMs = processing / decoded * 1000
                if (assembled && assembly != null) out.assemblyTimePerFrameMs = assembly / assembled * 1000
                if (jitterEmitted && jitterDelay != null) {
                    out.jitterBufferDelayMs = jitterDelay / jitterEmitted * 1000
                    currentTelemetry()?.onWebRtcJitterBuffer(out.jitterBufferDelayMs)
                }
                if (jitterEmitted && jitterTarget != null) out.jitterBufferTargetMs = jitterTarget / jitterEmitted * 1000
                if (bytes != null && intervalS) out.videoBitrateKbps = bytes * 8 / 1000 / intervalS
                if (lost != null && received != null && lost + received > 0) out.packetLossPercent = lost / (lost + received) * 100
            }
            if (value.type == "inbound-rtp" && value.kind == "audio") {
                out.audioPacketsLost = value.packetsLost
                out.audioJitterMs = (value.jitter ?? 0) * 1000
                out.audioConcealedSamples = value.concealedSamples
                const delay = this.delta("audioJitterBufferDelay", value.jitterBufferDelay)
                const emitted = this.delta("audioJitterBufferEmittedCount", value.jitterBufferEmittedCount)
                if (emitted && delay != null) out.audioJitterBufferDelayMs = delay / emitted * 1000
            }
            if (value.type == "codec" && typeof value.mimeType == "string" && value.mimeType.startsWith("video/")) {
                out.codec = value.mimeType.substring(6)
                out.codecSdpFmtpLine = value.sdpFmtpLine
            }
            if (value.type == "candidate-pair" && value.id == selectedPairId) {
                if (value.currentRoundTripTime != null) out.relayToClientRttMs = value.currentRoundTripTime * 1000
                if (value.availableIncomingBitrate != null) out.availableIncomingBitrateKbps = value.availableIncomingBitrate / 1000
                const local = stats.get(value.localCandidateId)
                const remote = stats.get(value.remoteCandidateId)
                if (local) out.localCandidate = `${local.candidateType} ${local.protocol}${local.relayProtocol ? ` via ${local.relayProtocol}` : ""}`
                if (remote) out.remoteCandidate = `${remote.candidateType} ${remote.protocol}`
            }
        }

        if (this.relayStats?.host_rtt_ms != null) {
            out.hostToRelayRttMs = this.relayStats.host_rtt_ms
            out.hostToRelayRttVarianceMs = this.relayStats.host_rtt_variance_ms ?? 0
        }

        return out
    }

    private onStatsChannelMessage(event: MessageEvent) {
        if (typeof event.data != "string") {
            return
        }
        try {
            const message = JSON.parse(event.data) as WebSocketClientboundMessage
            if ("Stats" in message && "RelayStats" in message.Stats) {
                this.relayStats = message.Stats.RelayStats
                currentTelemetry()?.onRelayStats(message.Stats.RelayStats)
            }
        } catch (error) {
            this.logger?.debug(`failed to parse relay stats: ${error}`)
        }
    }
}

class WebRtcControlStream implements IControlStream {

    private logger?: Logger

    private config: ControlPacketConfig | null = null

    private channel: RTCDataChannel | null = null
    private mouseAbsolute: RTCDataChannel
    private mouse: RTCDataChannel
    private keysCompact: RTCDataChannel
    private keys: RTCDataChannel
    private touch: RTCDataChannel
    private controller: RTCDataChannel

    // Input Batching
    private mouseState:
        { x: number, y: number, referenceWidth: number, referenceHeight: number } |
        { moveX: number, moveY: number }
        = { moveX: 0, moveY: 0 }
    private mouseScrollX = 0
    private mouseScrollY = 0
    private mousePositionDirty = false
    private inputFlushFrame: number | null = null
    private inputBatchingClosed = false
    private keyStateDirty = false
    private keyStateRepeatUntil = 0
    private lastKeyStateSentAt = 0

    private remoteKeyStates: Set<number> = new Set()
    private currentPressedKeys: Set<number> = new Set()
    private keyStatesSequenceNumber = 0

    private controllerStates: Array<boolean> = []

    // Buffering
    private packetBuffer: Array<ControlPacket> = []

    constructor(peer: RTCPeerConnection, logger?: Logger) {
        this.logger = logger

        for (let i = 0; i < 16; i++) {
            this.controllerStates.push(false)
        }

        this.mouseAbsolute = peer.createDataChannel("moonlight.control.mouseAbsolute", {
            ordered: false,
            maxRetransmits: 0,
        })
        this.mouseAbsolute.bufferedAmountLowThreshold = this.maxBufferedAmount(this.mouseAbsolute)

        this.mouse = peer.createDataChannel("moonlight.control.mouse", {
            ordered: false,
            maxPacketLifeTime: 30,
        })
        this.mouse.bufferedAmountLowThreshold = this.maxBufferedAmount(this.mouse)

        this.keysCompact = peer.createDataChannel("moonlight.control.keysCompact", {
            ordered: false,
            maxRetransmits: 0,
        })
        this.keysCompact.bufferedAmountLowThreshold = this.maxBufferedAmount(this.keysCompact)

        this.keys = peer.createDataChannel("moonlight.control.keys")
        this.keys.bufferedAmountLowThreshold = this.maxBufferedAmount(this.keys)

        this.touch = peer.createDataChannel("moonlight.control.touch")
        this.touch.bufferedAmountLowThreshold = this.maxBufferedAmount(this.touch)

        this.controller = peer.createDataChannel("moonlight.control.controller", {
            ordered: false,
            maxRetransmits: 0,
        })
        this.controller.bufferedAmountLowThreshold = this.maxBufferedAmount(this.controller)
    }

    close() {
        this.inputBatchingClosed = true
        if (this.inputFlushFrame != null) {
            globalObject().cancelAnimationFrame(this.inputFlushFrame)
            this.inputFlushFrame = null
        }
    }

    private maxBufferedAmount(channel: RTCDataChannel): number {
        switch (channel) {
            case this.mouseAbsolute:
            case this.mouse:
            case this.keysCompact:
            case this.keys:
                return 512
            case this.controller:
                return 4 * 512
            case this.touch:
                return 16 * 1024
            case this.channel:
                return 16 * 1024
            default:
                throw "tried to get the max buffered amount of an unknown data channel"
        }
    }

    setChannel(channel: RTCDataChannel | null, config?: ControlPacketConfig): void {
        if (channel && config) {
            this.channel = channel

            this.config = config

            this.channel.binaryType = "arraybuffer"

            this.channel.addEventListener("open", this.boundTrySendBufferedPackets)
            this.channel.addEventListener("bufferedamountlow", this.boundTrySendBufferedPackets)
            this.channel.addEventListener("message", this.boundMessage)

            this.channel.bufferedAmountLowThreshold = this.maxBufferedAmount(this.channel)

            this.trySendBufferedPackets()
        } else {
            this.channel?.removeEventListener("open", this.boundTrySendBufferedPackets)
            this.channel?.removeEventListener("bufferedamountlow", this.boundTrySendBufferedPackets)
            this.channel?.removeEventListener("message", this.boundMessage)

            this.channel = null
        }
    }

    onreceive: ((packet: ControlPacket) => void) | null = null

    private boundMessage = this.onMessage.bind(this)
    private onMessage(event: MessageEvent) {
        if (!this.config) {
            throw "packet config not configured, but a packet was received"
        }

        const packet = controlPacketDeserialize(this.config, PacketDirection.ClientBound, event.data)

        if (packet && this.onreceive) {
            this.onreceive(packet)
        }
    }

    send(input: ClientInputEvent): void {
        const LI_ROT_UNKNOWN = 65535
        const LI_TILT_UNKNOWN = 255
        const MC_HEADER_B = 0x001A
        const MC_MID_B = 0x0014
        const MC_TAIL_A = 0x009C
        const MC_TAIL_B = 0x0055

        let controllerNumber
        switch (input.tag) {
            case ClientInputEvent_Tags.MouseMoveAbsolute:
                this.mouseState = {
                    x: input.inner.x,
                    y: input.inner.y,
                    referenceWidth: input.inner.referenceWidth,
                    referenceHeight: input.inner.referenceHeight,
                }
                this.mousePositionDirty = true
                this.scheduleInputFlush()
                break
            case ClientInputEvent_Tags.MouseMoveRelative:
                if ("moveX" in this.mouseState) {
                    this.mouseState.moveX += input.inner.deltaX
                    this.mouseState.moveY += input.inner.deltaY
                } else {
                    this.mouseState = {
                        moveX: input.inner.deltaX,
                        moveY: input.inner.deltaY
                    }
                }
                this.mousePositionDirty = true
                this.scheduleInputFlush()
                break
            case ClientInputEvent_Tags.MouseScrollVertical:
                this.mouseScrollY += input.inner.scrollY
                this.scheduleInputFlush()
                break
            case ClientInputEvent_Tags.MouseScrollHorizontal:
                this.mouseScrollX += input.inner.scrollX
                this.scheduleInputFlush()
                break
            case ClientInputEvent_Tags.MouseButton:
                let keyCode = null
                switch (input.inner.button) {
                    case MouseButton.Left:
                        keyCode = StreamKeys.VK_LBUTTON
                        break
                    case MouseButton.Middle:
                        keyCode = StreamKeys.VK_MBUTTON
                        break
                    case MouseButton.Right:
                        keyCode = StreamKeys.VK_RBUTTON
                        break
                    case MouseButton.X1:
                        keyCode = StreamKeys.VK_XBUTTON1
                        break
                    case MouseButton.X2:
                        keyCode = StreamKeys.VK_XBUTTON2
                        break
                }

                if (keyCode) {
                    if (input.inner.action == MouseButtonAction.Press) {
                        this.currentPressedKeys.add(keyCode)
                    } else {
                        this.currentPressedKeys.delete(keyCode)
                    }
                }

                this.markKeyStateDirty()
                break
            case ClientInputEvent_Tags.Keyboard:
                if (input.inner.action == KeyAction.Down) {
                    this.currentPressedKeys.add(input.inner.keyCode)
                } else {
                    this.currentPressedKeys.delete(input.inner.keyCode)
                }

                this.markKeyStateDirty()
                break
            case ClientInputEvent_Tags.ControllerConnect:
                controllerNumber = input.inner.controllerNumber % 16

                this.controllerStates[controllerNumber] = true

                this.sendRaw(new ControlPacket.ControllerArrival({
                    controllerNumber,
                    ty: input.inner.ty,
                    supportedButtons: input.inner.supportedButtons,
                    capabilities: input.inner.capabilities,
                }))
                break
            case ClientInputEvent_Tags.ControllerState:
                controllerNumber = input.inner.controllerNumber % 16

                const controllerBitflags = createControllerPacketBitflags(input.inner.pressedButtons)

                if (this.controllerStates[controllerNumber]) {
                    this.trySendOn(this.controller, new ControlPacket.ControllerState({
                        headerB: MC_HEADER_B,
                        controllerNumber,
                        activeGamepadMask: this.getControllerMask(),
                        midB: MC_MID_B,
                        buttonFlags: controllerBitflags & 0xFFFF,
                        leftTrigger: Math.min(Math.max(input.inner.leftTrigger, 0), 1) * U8_MAX,
                        rightTrigger: Math.min(Math.max(input.inner.rightTrigger, 0), 1) * U8_MAX,
                        leftStickX: Math.min(Math.max(input.inner.leftStickX, -1), 1) * I16_MAX,
                        leftStickY: Math.min(Math.max(input.inner.leftStickY, -1), 1) * I16_MAX,
                        rightStickX: Math.min(Math.max(input.inner.rightStickX, -1), 1) * I16_MAX,
                        rightStickY: Math.min(Math.max(input.inner.rightStickY, -1), 1) * I16_MAX,
                        tailA: MC_TAIL_A,
                        buttonFlags2: (controllerBitflags >> 16) & 0xFFFF,
                        tailB: MC_TAIL_B,
                    }))
                } else {
                    console.debug("cannot send state for controller that wasn't added")
                }
                break
            case ClientInputEvent_Tags.ControllerDisconnect:
                controllerNumber = input.inner.controllerNumber % 16

                this.controllerStates[controllerNumber] = false

                this.sendRaw(new ControlPacket.ControllerState({
                    controllerNumber,
                    activeGamepadMask: this.getControllerMask(),
                    buttonFlags: 0,
                    buttonFlags2: 0,
                    headerB: 0,
                    leftStickX: 0,
                    leftStickY: 0,
                    leftTrigger: 0,
                    midB: 0,
                    rightStickX: 0,
                    rightStickY: 0,
                    rightTrigger: 0,
                    tailA: 0,
                    tailB: 0,
                }))
                break
            case ClientInputEvent_Tags.Touch:
                this.trySendOn(this.touch, new ControlPacket.Touch({
                    eventType: input.inner.eventType,
                    reserved: 0,
                    pointerId: input.inner.pointerId,
                    x: input.inner.x,
                    y: input.inner.y,
                    rotation: input.inner.rotation ?? LI_ROT_UNKNOWN,
                    contactAreaMajor: input.inner.contactAreaMajor,
                    contactAreaMinor: input.inner.contactAreaMinor,
                    pressureOrDistance: input.inner.pressureOrDistance,
                }))
                break
            case ClientInputEvent_Tags.Pen:
                this.sendRaw(new ControlPacket.Pen({
                    eventType: input.inner.eventType,
                    toolType: input.inner.toolType,
                    buttons: input.inner.buttons,
                    zero: 0,
                    x: input.inner.x,
                    y: input.inner.y,
                    pressureOrDistance: input.inner.pressureOrDistance,
                    rotation: input.inner.rotation ?? LI_ROT_UNKNOWN,
                    tilt: input.inner.tilt ?? LI_TILT_UNKNOWN,
                    zero2: 0,
                    contactAreaMajor: input.inner.contactAreaMajor,
                    contactAreaMinor: input.inner.contactAreaMinor,
                }))
                break
            default:
                throw "tried to send an unknown input to the server"
        }
    }

    sendRaw(packet: ControlPacket): void {
        this.packetBuffer.push(packet)

        this.trySendBufferedPackets()
    }

    private boundTrySendBufferedPackets = this.trySendBufferedPackets.bind(this)
    private trySendBufferedPackets() {
        if (!this.channel) {
            return
        }

        if (this.channel.readyState != "open") {
            return
        }

        // Try to send packets
        for (const packet of this.packetBuffer.splice(0)) {
            this.trySendOn(this.channel, packet)
        }
    }

    private boundSendBatchedInputs = this.sendBatchedInputs.bind(this)
    private scheduleInputFlush() {
        if (this.inputBatchingClosed || this.inputFlushFrame != null) {
            return
        }
        this.inputFlushFrame = globalObject().requestAnimationFrame(this.boundSendBatchedInputs)
    }

    private markKeyStateDirty() {
        const now = performance.now()
        this.keyStateRepeatUntil = now + KEY_STATE_REPEAT_MS

        if (this.keysCompact.readyState == "open") {
            this.sendKeysCompact()
            this.keyStateDirty = false
            this.lastKeyStateSentAt = now
        } else {
            this.keyStateDirty = true
        }
        this.scheduleInputFlush()
    }

    private sendBatchedInputs() {
        this.inputFlushFrame = null
        if (this.inputBatchingClosed) {
            return
        }

        const now = performance.now()

        // -- Send mouse
        if ("x" in this.mouseState) {
            if (this.mousePositionDirty && this.mouseAbsolute.readyState == "open") {
                this.trySendOn(this.mouseAbsolute, new ControlPacket.MouseMoveAbsolute({
                    x: this.mouseState.x,
                    y: this.mouseState.y,
                    referenceWidth: this.mouseState.referenceWidth,
                    referenceHeight: this.mouseState.referenceHeight,
                    unused: 0,
                }))
                this.mousePositionDirty = false
            }
        } else if (this.mousePositionDirty && this.mouse.readyState == "open") {
            if (this.mouseState.moveX != 0 || this.mouseState.moveY != 0) {
                this.trySendOn(this.mouse, new ControlPacket.MouseMoveRelative({
                    deltaX: this.mouseState.moveX,
                    deltaY: this.mouseState.moveY
                }))
            }

            this.mouseState = {
                moveX: 0,
                moveY: 0,
            }
            this.mousePositionDirty = false
        }

        // -- Send Mouse Scroll
        if (this.mouseScrollX != 0 && this.mouseAbsolute.readyState == "open") {
            this.trySendOn(this.mouseAbsolute, new ControlPacket.MouseHorizontalScroll({
                scrollAmount: this.mouseScrollX
            }))
            this.mouseScrollX = 0
        }
        if (this.mouseScrollY != 0 && this.mouseAbsolute.readyState == "open") {
            this.trySendOn(this.mouseAbsolute, new ControlPacket.MouseScroll({
                scrollAmount1: this.mouseScrollY,
                scrollAmount2: this.mouseScrollY,
                zero: 0,
            }))
            this.mouseScrollY = 0
        }

        const keyStateHeartbeatDue = now - this.lastKeyStateSentAt >= KEY_STATE_HEARTBEAT_MS
        const shouldRepeatKeyState = this.currentPressedKeys.size > 0 || now < this.keyStateRepeatUntil
        if (this.keysCompact.readyState == "open" && (this.keyStateDirty || (shouldRepeatKeyState && keyStateHeartbeatDue))) {
            this.sendKeysCompact()
            this.keyStateDirty = false
            this.lastKeyStateSentAt = now
        }

        if (
            this.mousePositionDirty ||
            this.mouseScrollX != 0 ||
            this.mouseScrollY != 0 ||
            this.keyStateDirty ||
            this.currentPressedKeys.size > 0 ||
            now < this.keyStateRepeatUntil
        ) {
            this.scheduleInputFlush()
        }
    }

    private sendKeysCompact() {
        // Get key modifiers for sending reliable keys as fallback
        let modifiers = { alt: false, ctrl: false, meta: false, shift: false }
        if (this.currentPressedKeys.has(StreamKeys.VK_SHIFT) || this.currentPressedKeys.has(StreamKeys.VK_LSHIFT) || this.currentPressedKeys.has(StreamKeys.VK_RSHIFT)) {
            modifiers.shift = true
        }
        if (this.currentPressedKeys.has(StreamKeys.VK_LWIN) || this.currentPressedKeys.has(StreamKeys.VK_RWIN)) {
            modifiers.meta = true
        }
        if (this.currentPressedKeys.has(StreamKeys.VK_CONTROL) || this.currentPressedKeys.has(StreamKeys.VK_LCONTROL) || this.currentPressedKeys.has(StreamKeys.VK_RCONTROL)) {
            modifiers.ctrl = true
        }
        if (this.currentPressedKeys.has(StreamKeys.VK_MENU) || this.currentPressedKeys.has(StreamKeys.VK_LMENU) || this.currentPressedKeys.has(StreamKeys.VK_RMENU)) {
            modifiers.alt = true
        }

        let keyStates = keyStatesEmpty()

        // Go through pressed keys
        for (const key of this.currentPressedKeys) {
            if (keyStatesCanStore(keyStates, key)) {
                keyStates = keyStatesSetPressed(keyStates, key, KeyAction.Down)
            } else {
                // only send reliable key press if the host doesn't know about it
                if (this.remoteKeyStates.has(key)) {
                    continue
                }

                this.trySendOn(this.keys, new ControlPacket.Keyboard({
                    action: KeyAction.Down,
                    flags: { sunshineNonNormalized: false },
                    keyCode: key,
                    modifiers,
                    zero: 0,
                }))

                this.remoteKeyStates.add(key)
            }
        }

        // Make a copy to not delete while iterating
        const remoteKeyStates = [...this.remoteKeyStates]

        for (const key of remoteKeyStates) {
            if (!this.currentPressedKeys.has(key) && !keyStatesCanStore(keyStates, key)) {
                this.trySendOn(this.keys, new ControlPacket.Keyboard({
                    action: KeyAction.Up,
                    flags: { sunshineNonNormalized: false },
                    keyCode: key,
                    modifiers,
                    zero: 0,
                }))

                this.remoteKeyStates.delete(key)
            }
        }

        // Send key states
        this.trySendOn(this.keysCompact, new ControlPacket.WebState({
            sequenceNumber: this.keyStatesSequenceNumber,
            keys: keyStates
        }))

        if (this.keyStatesSequenceNumber >= U16_MAX - 1) {
            this.keyStatesSequenceNumber = 0
        }
        this.keyStatesSequenceNumber += 1
    }

    private getControllerMask(): ActiveGamepads {
        const gamepads: Record<string, boolean> = {}

        for (let i = 0; i < 16; i++) {
            gamepads[`gamepad${i + 1}`] = this.controllerStates[i]
        }

        return gamepads as ActiveGamepads
    }

    private trySendOn(channel: RTCDataChannel, packet: ControlPacket) {
        if (!this.config) {
            return
        }
        if (channel.readyState != "open") {
            return
        }

        if (channel.bufferedAmount > this.maxBufferedAmount(channel)) {
            // Cannot send more packets because of buffered amount
            // -> Drop the packet
            return
        }

        const buffer = controlPacketSerialize(this.config, packet)
        if (buffer) {
            channel.send(buffer)
        }
    }
}
