package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

// ErrJoinRequired 连接建立后的首条信令不是 join 请求
var ErrJoinRequired = errors.New("first signal must be join request")

// WSSignalConn 封装单条客户端 WebSocket 连接，实现 rtc.ResponseSink 并提供并发安全发送与超时守护
type WSSignalConn struct {
	id        string
	ws        *websocket.Conn
	codec     protocol.Codec
	sendCh    chan []byte
	closeOnce sync.Once
	closedCh  chan struct{}
}

func NewWSSignalConn(ws *websocket.Conn, codec protocol.Codec) *WSSignalConn {
	var b [6]byte
	_, _ = rand.Read(b[:])
	ws.SetReadLimit(1024 * 1024) // 1MB 上限，足以容纳大型多聊 SDP

	c := &WSSignalConn{
		id:       "WS_" + hex.EncodeToString(b[:]),
		ws:       ws,
		codec:    codec,
		sendCh:   make(chan []byte, 128),
		closedCh: make(chan struct{}),
	}
	go c.writePump()
	return c
}

func (c *WSSignalConn) ConnectionID() string {
	return c.id
}

func (c *WSSignalConn) WriteResponse(resp *protocol.SignalResponse) error {
	payload, err := c.codec.MarshalResponse(resp)
	if err != nil {
		return err
	}
	select {
	case <-c.closedCh:
		return websocket.CloseError{Code: websocket.StatusGoingAway}
	case c.sendCh <- payload:
		return nil
	default:
		// 发送队列积压溢出说明底层 TCP 已死锁，主动断开触发客户端 30s 重连恢复
		c.Close()
		return websocket.CloseError{Code: websocket.StatusPolicyViolation}
	}
}

// RejectAndClose 同步写出错误信令后立即关闭连接（避免 Close 与异步写队列竞争导致错误丢失）
func (c *WSSignalConn) RejectAndClose(msg string) {
	defer c.Close()
	payload, err := c.codec.MarshalResponse(&protocol.SignalResponse{Error: msg})
	if err != nil {
		return
	}
	msgType := websocket.MessageText
	if c.codec.IsBinary() {
		msgType = websocket.MessageBinary
	}
	writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.ws.Write(writeCtx, msgType, payload)
}

// ReadJoinRequest 读取连接建立后的第一条信令，必须为 join（携带声网 appId 与 rtcToken）
func (c *WSSignalConn) ReadJoinRequest(ctx context.Context, timeout time.Duration) (*protocol.JoinRequest, error) {
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, data, err := c.ws.Read(readCtx)
	if err != nil {
		return nil, err
	}
	req, err := c.codec.UnmarshalRequest(data)
	if err != nil || req == nil || req.Join == nil {
		return nil, ErrJoinRequired
	}
	return req.Join, nil
}

func (c *WSSignalConn) ReadLoop(ctx context.Context, readTimeout time.Duration, onReq func(context.Context, *protocol.SignalRequest)) {
	defer c.Close()
	if readTimeout <= 0 {
		readTimeout = 35 * time.Second
	}

	for {
		readCtx, cancel := context.WithTimeout(ctx, readTimeout)
		_, data, err := c.ws.Read(readCtx)
		cancel()
		if err != nil {
			return
		}
		req, err := c.codec.UnmarshalRequest(data)
		if err != nil {
			continue
		}
		onReq(ctx, req)
	}
}

func (c *WSSignalConn) writePump() {
	msgType := websocket.MessageText
	if c.codec.IsBinary() {
		msgType = websocket.MessageBinary
	}

	for {
		select {
		case <-c.closedCh:
			return
		case payload := <-c.sendCh:
			writeCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			err := c.ws.Write(writeCtx, msgType, payload)
			cancel()
			if err != nil {
				c.Close()
				return
			}
		}
	}
}

func (c *WSSignalConn) Close() {
	c.closeOnce.Do(func() {
		close(c.closedCh)
		_ = c.ws.Close(websocket.StatusNormalClosure, "closed")
	})
}
