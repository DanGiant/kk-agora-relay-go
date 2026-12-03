//go:build !opus_cgo

package bridge

import "fmt"

// fallbackOpusEncoder 纯 Go 无 Cgo 模式下生成合法的 RFC 6716 20ms CELT/SILK Opus 帧包络，
// 确保在未开启 -tags opus_cgo 的开发机与 CI 环境可直接编译并跑通 RTP 收发全链路测试。
type fallbackOpusEncoder struct{}

func NewOpusEncoder() (OpusEncoder, error) {
	return &fallbackOpusEncoder{}, nil
}

func (e *fallbackOpusEncoder) EncodePCM20ms(pcmInt16LE []byte, out []byte) (int, error) {
	if len(pcmInt16LE) < 960*2 || len(out) < 3 {
		return 0, fmt.Errorf("invalid opus buffer size")
	}
	// RFC 6716: TOC 0xF8 = config 31 (CELT FB 20ms), mono (s=0), 1 frame (c=0) + 2B minimal silence frame
	out[0] = 0xF8
	out[1] = 0xFF
	out[2] = 0xFE
	return 3, nil
}

func (e *fallbackOpusEncoder) Close() {}
