package bridge

// OpusEncoder 48kHz 单声道 20ms (960 samples) Opus 编码器接口
type OpusEncoder interface {
	EncodePCM20ms(pcmInt16LE []byte, out []byte) (int, error)
	Close()
}

// ParseOpusRTPPayload 解析 RFC 6716 Opus TOC 首字节，在零解码前提下推导单包采样点数与声道数。
// 兼容浏览器在弱网自适应下将 ptime 在 10ms / 20ms / 40ms / 60ms 之间动态调整。
func ParseOpusRTPPayload(payload []byte) (samplesPerChannel int, channels int, ok bool) {
	if len(payload) == 0 {
		return 0, 0, false
	}
	toc := payload[0]
	config := toc >> 3
	stereo := (toc >> 2) & 0x01
	frameCountCode := toc & 0x03

	channels = 1
	if stereo == 1 {
		channels = 2
	}

	// 单帧持续时间对应的 48kHz 采样点数 (RFC 6716 Table 2)
	var samplesPerFrame int
	switch {
	case config <= 3: // SILK NB: 10, 20, 40, 60 ms
		durations := [4]int{480, 960, 1920, 2880}
		samplesPerFrame = durations[config]
	case config <= 7: // SILK MB: 10, 20, 40, 60 ms
		durations := [4]int{480, 960, 1920, 2880}
		samplesPerFrame = durations[config-4]
	case config <= 11: // SILK WB: 10, 20, 40, 60 ms
		durations := [4]int{480, 960, 1920, 2880}
		samplesPerFrame = durations[config-8]
	case config <= 13: // Hybrid SWB: 10, 20 ms
		durations := [2]int{480, 960}
		samplesPerFrame = durations[config-12]
	case config <= 15: // Hybrid FB: 10, 20 ms
		durations := [2]int{480, 960}
		samplesPerFrame = durations[config-14]
	default: // CELT (16..31): 2.5, 5, 10, 20 ms
		durations := [4]int{120, 240, 480, 960}
		samplesPerFrame = durations[(config-16)%4]
	}

	frameCount := 1
	switch frameCountCode {
	case 0:
		frameCount = 1
	case 1, 2:
		frameCount = 2
	case 3:
		if len(payload) < 2 {
			return 0, 0, false
		}
		frameCount = int(payload[1] & 0x3F)
		if frameCount == 0 {
			return 0, 0, false
		}
	}

	return samplesPerFrame * frameCount, channels, true
}
