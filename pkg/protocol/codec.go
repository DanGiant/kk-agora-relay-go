package protocol

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
)

type WireFormat string

const (
	WireFormatJSON   WireFormat = "json"
	WireFormatBinary WireFormat = "proto"
)

const binaryMagic byte = 0x4B // 'K' binary envelope header

// Codec 抽象 WebSocket 信令序列化器，同时支持可读 JSON 文本帧与紧凑二进制帧
type Codec interface {
	Format() WireFormat
	IsBinary() bool
	MarshalResponse(resp *SignalResponse) ([]byte, error)
	UnmarshalRequest(data []byte) (*SignalRequest, error)
}

func NewCodec(format string) Codec {
	if format == string(WireFormatBinary) {
		return &binaryCodec{}
	}
	return &jsonCodec{}
}

type jsonCodec struct{}

func (c *jsonCodec) Format() WireFormat { return WireFormatJSON }
func (c *jsonCodec) IsBinary() bool     { return false }

func (c *jsonCodec) MarshalResponse(resp *SignalResponse) ([]byte, error) {
	return json.Marshal(resp)
}

func (c *jsonCodec) UnmarshalRequest(data []byte) (*SignalRequest, error) {
	var req SignalRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, fmt.Errorf("unmarshal json signal request: %w", err)
	}
	return &req, nil
}

// binaryCodec 使用魔数头 + 按需压缩二进制封装（当接入端生成 pb.go 后可无缝替换为 proto.Marshal）
type binaryCodec struct{}

func (c *binaryCodec) Format() WireFormat { return WireFormatBinary }
func (c *binaryCodec) IsBinary() bool     { return true }

func (c *binaryCodec) MarshalResponse(resp *SignalResponse) ([]byte, error) {
	raw, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	// 大于 512B 的 SDP Offer/ParticipantUpdate 自动采用紧凑压缩二进制帧
	if len(raw) >= 512 {
		var buf bytes.Buffer
		buf.WriteByte(binaryMagic)
		buf.WriteByte(1) // compressed flag
		zw := gzip.NewWriter(&buf)
		if _, err := zw.Write(raw); err != nil {
			return nil, err
		}
		if err := zw.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	out := make([]byte, 2+len(raw))
	out[0] = binaryMagic
	out[1] = 0 // uncompressed flag
	copy(out[2:], raw)
	return out, nil
}

func (c *binaryCodec) UnmarshalRequest(data []byte) (*SignalRequest, error) {
	payload := data
	if len(data) >= 2 && data[0] == binaryMagic {
		if data[1] == 1 {
			zr, err := gzip.NewReader(bytes.NewReader(data[2:]))
			if err != nil {
				return nil, err
			}
			defer zr.Close()
			decompressed, err := io.ReadAll(io.LimitReader(zr, 2*1024*1024))
			if err != nil {
				return nil, err
			}
			payload = decompressed
		} else {
			payload = data[2:]
		}
	}
	var req SignalRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("unmarshal binary signal request: %w", err)
	}
	return &req, nil
}
