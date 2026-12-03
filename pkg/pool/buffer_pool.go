package pool

import (
	"sync"
	"sync/atomic"
)

const (
	// MTUBufferSize 用于单个 RTP 包净荷或网络包组装 (1500B)
	MTUBufferSize = 1500
	// PCM10msBufferSize 用于 48kHz 单声道 10ms int16 PCM 拷贝 (480 * 2 = 960B)
	PCM10msBufferSize = 960
	// SmallVideoFrameSize 用于常规 P 帧拷贝 (64KB)
	SmallVideoFrameSize = 64 * 1024
	// MediumVideoFrameSize 用于高码率 P 帧或普通关键帧拷贝 (256KB)
	MediumVideoFrameSize = 256 * 1024
	// LargeVideoFrameSize 用于 1080p IDR 关键帧或 YUV420 帧拷贝 (1.5MB)
	LargeVideoFrameSize = 1536 * 1024
)

var (
	mtuPool = sync.Pool{
		New: func() any {
			b := make([]byte, MTUBufferSize)
			return &b
		},
	}
	pcmPool = sync.Pool{
		New: func() any {
			b := make([]byte, PCM10msBufferSize)
			return &b
		},
	}
	smallVideoPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, SmallVideoFrameSize)
			return &b
		},
	}
	mediumVideoPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, MediumVideoFrameSize)
			return &b
		},
	}
	largeVideoPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, LargeVideoFrameSize)
			return &b
		},
	}

	poolHits   atomic.Uint64
	poolMisses atomic.Uint64
)

// GetMTUBuffer 获取长度为 size (<= 1500) 的切片
func GetMTUBuffer(size int) []byte {
	if size > MTUBufferSize {
		poolMisses.Add(1)
		return make([]byte, size)
	}
	poolHits.Add(1)
	bp := mtuPool.Get().(*[]byte)
	return (*bp)[:size]
}

// PutMTUBuffer 归还 MTU 切片
func PutMTUBuffer(b []byte) {
	if cap(b) == MTUBufferSize {
		full := b[:MTUBufferSize]
		mtuPool.Put(&full)
	}
}

// CopyPCM10ms 用于在 Cgo 音频回调中零堆分配深拷贝瞬态 PCM 数据
func CopyPCM10ms(src []byte) []byte {
	if len(src) <= PCM10msBufferSize {
		poolHits.Add(1)
		bp := pcmPool.Get().(*[]byte)
		dst := (*bp)[:len(src)]
		copy(dst, src)
		return dst
	}
	poolMisses.Add(1)
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

// PutPCMBuffer 归还 PCM 切片
func PutPCMBuffer(b []byte) {
	if cap(b) == PCM10msBufferSize {
		full := b[:PCM10msBufferSize]
		pcmPool.Put(&full)
	}
}

// GetVideoBuffer 按预估大小从分级池获取空切片 (len=0, cap>=expectedCap)
func GetVideoBuffer(expectedCap int) []byte {
	switch {
	case expectedCap <= SmallVideoFrameSize:
		poolHits.Add(1)
		bp := smallVideoPool.Get().(*[]byte)
		return (*bp)[:0]
	case expectedCap <= MediumVideoFrameSize:
		poolHits.Add(1)
		bp := mediumVideoPool.Get().(*[]byte)
		return (*bp)[:0]
	case expectedCap <= LargeVideoFrameSize:
		poolHits.Add(1)
		bp := largeVideoPool.Get().(*[]byte)
		return (*bp)[:0]
	default:
		poolMisses.Add(1)
		return make([]byte, 0, expectedCap)
	}
}

// CopyVideoBuffer 用于在 Cgo 视频回调中同步深拷贝瞬态编码帧或 YUV 帧
func CopyVideoBuffer(src []byte) []byte {
	buf := GetVideoBuffer(len(src))
	buf = append(buf, src...)
	return buf
}

// PutVideoBuffer 按容量归还视频缓冲切片
func PutVideoBuffer(b []byte) {
	c := cap(b)
	switch c {
	case SmallVideoFrameSize:
		empty := b[:0]
		smallVideoPool.Put(&empty)
	case MediumVideoFrameSize:
		empty := b[:0]
		mediumVideoPool.Put(&empty)
	case LargeVideoFrameSize:
		empty := b[:0]
		largeVideoPool.Put(&empty)
	}
}

// Stats 返回缓冲池命中统计
func Stats() (hits, misses uint64) {
	return poolHits.Load(), poolMisses.Load()
}
