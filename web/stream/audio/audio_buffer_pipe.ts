import { globalObject } from "../../util"
import { Pipe, PipeInfo } from "../pipeline/index"
import { addPipePassthrough } from "../pipeline/pipes"
import { AudioPcmUnit, AudioPlayerSetup, NodeAudioPlayer, PcmAudioPlayer } from "./index"

export class AudioBufferPipe implements PcmAudioPlayer {
    static readonly pipeName = "AudioBufferPipe"

    static async getInfo(): Promise<PipeInfo> {
        return {
            environmentSupported: "AudioBufferSourceNode" in globalObject()
        }
    }

    static readonly baseType = "audionode"
    static readonly type = "audiopcm"

    readonly implementationName: string

    private base: NodeAudioPlayer

    constructor(base: NodeAudioPlayer) {
        this.implementationName = `audio_pcm_buffer -> ${base.implementationName}`
        this.base = base

        addPipePassthrough(this)
    }

    private channels: number = -1
    private sampleRate: number = -1

    private node: AudioNode | null = null
    private worklet: AudioWorkletNode | null = null
    private loadingWorklet = false
    private workletPackets = 0

    async setup(setup: AudioPlayerSetup) {
        this.channels = setup.channels
        this.sampleRate = setup.sampleRate

        await this.base.setup(setup)
        const context = this.base.getAudioContext()
        const gain = context.createGain()
        this.node = gain
        this.base.setSource(gain)

        if (context.audioWorklet && typeof AudioWorkletNode == "function") {
            this.loadingWorklet = true
            try {
                await context.audioWorklet.addModule(new URL("./audio_worklet.js", import.meta.url))
                if (this.node != gain) return
                const worklet = new AudioWorkletNode(context, "moonlight-pcm", {
                    numberOfInputs: 0,
                    outputChannelCount: [setup.channels],
                })
                worklet.port.onmessage = () => this.workletPackets--
                worklet.connect(gain)
                this.worklet = worklet
            } catch {
                // The scheduled buffer path also works in contexts without AudioWorklet access.
            } finally {
                this.loadingWorklet = false
            }
        }
    }

    cleanup(): void {
        this.worklet?.port.close()
        this.worklet?.disconnect()
        this.worklet = null
        this.node = null
        this.base.cleanup()
    }

    private hadUserInteraction = false

    onUserInteraction() {
        this.hadUserInteraction = true
        if (this.node) void this.base.getAudioContext().resume().catch(() => {})
        this.base.onUserInteraction()
    }

    private nextAudioPlayTime: number | null = null

    playPcm(unit: AudioPcmUnit): void {
        if (!this.node || !this.hadUserInteraction || this.loadingWorklet) return
        const context = this.base.getAudioContext()
        if (context.state !== "running") return
        if (this.worklet) {
            if (this.workletPackets < 8) {
                this.worklet.port.postMessage(unit.channelData)
                this.workletPackets++
            }
            return
        }

        const TARGET_LATENCY_SECS = 0.12
        const MAX_LATENCY_SECS = 0.25

        const now = this.base.getAudioContext().currentTime

        if (this.nextAudioPlayTime == null) {
            this.nextAudioPlayTime = now + TARGET_LATENCY_SECS
        }

        let ahead = this.nextAudioPlayTime - this.base.getAudioContext().currentTime

        // Too far ahead -> gently pull back audio
        if (ahead > MAX_LATENCY_SECS) {
            console.debug("Audio too far ahead, trimming latency");
            this.nextAudioPlayTime = now + TARGET_LATENCY_SECS;
            ahead = TARGET_LATENCY_SECS;
        }

        // Underrun -> jump forward
        if (ahead < 0) {
            console.debug("Audio underrun")

            // We are behind (underrun), jump to current time + small buffer
            this.nextAudioPlayTime = now + TARGET_LATENCY_SECS;
        }

        const buffer = context.createBuffer(this.channels, unit.channelData[0].length, this.sampleRate)

        for (let channel = 0; channel < this.channels; channel++) {
            const channelPcm = unit.channelData[channel]

            buffer.copyToChannel(channelPcm, channel)
        }

        const source = context.createBufferSource()
        source.buffer = buffer
        source.connect(this.node)

        source.start(this.nextAudioPlayTime)
        this.nextAudioPlayTime += buffer.duration

        source.onended = () => source.disconnect()
    }

    getBase(): Pipe | null {
        return this.base
    }
}
