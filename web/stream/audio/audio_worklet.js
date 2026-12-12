// Audio rendering runs in 128-sample quanta. Keep about 20 ms ready and cap
// the queue at 80 ms so a temporary stall cannot add persistent latency.
class MoonlightPcmProcessor extends AudioWorkletProcessor {
    constructor(options) {
        super()
        this.capacity = Math.ceil(sampleRate * 0.08)
        this.target = Math.ceil(sampleRate * 0.02)
        this.channels = Array.from({ length: options.outputChannelCount[0] },
            () => new Float32Array(this.capacity))
        this.head = 0
        this.length = 0
        this.playing = false
        this.port.onmessage = ({ data }) => {
            this.enqueue(data)
            this.port.postMessage(null)
        }
    }

    enqueue(data) {
        const samples = Math.min(data[0].length, this.capacity)
        if (this.length + samples > this.capacity) {
            const trim = this.length - Math.max(0, this.target - samples)
            this.head = (this.head + trim) % this.capacity
            this.length -= trim
        }
        const tail = (this.head + this.length) % this.capacity
        const first = Math.min(samples, this.capacity - tail)
        for (let channel = 0; channel < this.channels.length; channel++) {
            const input = data[channel].subarray(data[channel].length - samples)
            this.channels[channel].set(input.subarray(0, first), tail)
            this.channels[channel].set(input.subarray(first), 0)
        }
        this.length += samples
    }

    process(_inputs, [output]) {
        if (!this.playing && this.length < this.target) return true
        const frames = output[0].length
        const available = Math.min(frames, this.length)
        for (let channel = 0; channel < output.length; channel++) {
            const input = this.channels[channel]
            const out = output[channel]
            for (let i = 0; i < available; i++) {
                out[i] = input[(this.head + i) % this.capacity]
            }
        }
        this.head = (this.head + available) % this.capacity
        this.length -= available
        this.playing = available == frames
        return true
    }
}

registerProcessor("moonlight-pcm", MoonlightPcmProcessor)
