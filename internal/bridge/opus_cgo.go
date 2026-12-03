//go:build opus_cgo

package bridge

/*
#cgo pkg-config: opus
#include <opus.h>

static int kk_opus_configure_voip(OpusEncoder *enc) {
    opus_encoder_ctl(enc, OPUS_SET_BITRATE(32000));
    opus_encoder_ctl(enc, OPUS_SET_INBAND_FEC(1));
    opus_encoder_ctl(enc, OPUS_SET_PACKET_LOSS_PERC(10));
    opus_encoder_ctl(enc, OPUS_SET_DTX(1));
    opus_encoder_ctl(enc, OPUS_SET_COMPLEXITY(5));
    return 0;
}
*/
import "C"

import (
	"fmt"
	"unsafe"
)

type cgoOpusEncoder struct {
	enc *C.OpusEncoder
}

// NewOpusEncoder 使用系统 libopus (-tags opus_cgo) 创建超低开销 48kHz 单声道编码器
func NewOpusEncoder() (OpusEncoder, error) {
	var cErr C.int
	enc := C.opus_encoder_create(48000, 1, C.OPUS_APPLICATION_VOIP, &cErr)
	if cErr != C.OPUS_OK || enc == nil {
		return nil, fmt.Errorf("opus_encoder_create failed: %d", int(cErr))
	}
	C.kk_opus_configure_voip(enc)
	return &cgoOpusEncoder{enc: enc}, nil
}

func (e *cgoOpusEncoder) EncodePCM20ms(pcmInt16LE []byte, out []byte) (int, error) {
	if len(pcmInt16LE) < 960*2 {
		return 0, fmt.Errorf("expected 1920 bytes for 20ms 48kHz mono PCM, got %d", len(pcmInt16LE))
	}
	pcmPtr := (*C.opus_int16)(unsafe.Pointer(&pcmInt16LE[0]))
	outPtr := (*C.uchar)(unsafe.Pointer(&out[0]))
	n := C.opus_encode(e.enc, pcmPtr, 960, outPtr, C.opus_int32(len(out)))
	if n < 0 {
		return 0, fmt.Errorf("opus_encode error: %d", int(n))
	}
	return int(n), nil
}

func (e *cgoOpusEncoder) Close() {
	if e.enc != nil {
		C.opus_encoder_destroy(e.enc)
		e.enc = nil
	}
}
