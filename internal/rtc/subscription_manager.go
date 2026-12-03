package rtc

import (
	"sync"

	"github.com/kk-rtc/kk-agora-relay-go/internal/agora"
	"github.com/kk-rtc/kk-agora-relay-go/internal/bridge"
	"github.com/kk-rtc/kk-agora-relay-go/pkg/protocol"
)

type RemotePeerState struct {
	UID            string
	AudioPublished bool
	AudioMuted     bool
	VideoPublished bool
	VideoMuted     bool
	SubAudio       bool
	SubVideo       bool
	Quality        protocol.VideoQuality
}

// SubscriptionManager 统一治理单聊自动订阅与多聊按需订阅、视口翻页及高低流动态切换
type SubscriptionManager struct {
	autoSubscribe bool
	agoraSess     *agora.Session
	mediaBridge   *bridge.MediaBridge

	mu    sync.RWMutex
	peers map[string]*RemotePeerState
}

func NewSubscriptionManager(autoSubscribe bool, agoraSess *agora.Session, mediaBridge *bridge.MediaBridge) *SubscriptionManager {
	return &SubscriptionManager{
		autoSubscribe: autoSubscribe,
		agoraSess:     agoraSess,
		mediaBridge:   mediaBridge,
		peers:         make(map[string]*RemotePeerState),
	}
}

func (s *SubscriptionManager) OnRemoteUserJoined(uid string) protocol.ParticipantInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.getOrCreateLocked(uid)
	return toParticipantInfo(st, "ACTIVE")
}

func (s *SubscriptionManager) OnRemoteUserLeft(uid string) protocol.ParticipantInfo {
	s.mu.Lock()
	delete(s.peers, uid)
	s.mu.Unlock()

	s.mediaBridge.RemoveRemotePeer(uid)
	return protocol.ParticipantInfo{
		SID:   "RM_" + uid,
		UID:   uid,
		State: "DISCONNECTED",
	}
}

func (s *SubscriptionManager) OnRemoteAudioStateChanged(uid string, published, muted bool) protocol.ParticipantInfo {
	s.mu.Lock()
	st := s.getOrCreateLocked(uid)
	st.AudioPublished = published
	st.AudioMuted = muted
	shouldSub := (s.autoSubscribe || st.SubAudio) && published
	if shouldSub {
		st.SubAudio = true
	}
	info := toParticipantInfo(st, "ACTIVE")
	s.mu.Unlock()

	if shouldSub {
		_ = s.agoraSess.SubscribeAudio(uid)
	} else if !published {
		_ = s.agoraSess.UnsubscribeAudio(uid)
		s.mediaBridge.RemoveRemotePeer(uid)
	}
	return info
}

func (s *SubscriptionManager) OnRemoteVideoStateChanged(uid string, published, muted bool) protocol.ParticipantInfo {
	s.mu.Lock()
	st := s.getOrCreateLocked(uid)
	st.VideoPublished = published
	st.VideoMuted = muted

	shouldSub := (s.autoSubscribe || st.SubVideo) && published
	var streamType agora.VideoStreamType
	if shouldSub {
		st.SubVideo = true
		if st.Quality == "" {
			// 多聊超过 4 路并发视频时，新进宫格默认以小流订阅节省带宽
			if s.activeSubscribedVideoCountLocked() >= 4 {
				st.Quality = protocol.VideoQualityLow
			} else {
				st.Quality = protocol.VideoQualityHigh
			}
		}
		streamType = toAgoraStreamType(st.Quality)
	}
	info := toParticipantInfo(st, "ACTIVE")
	s.mu.Unlock()

	if shouldSub {
		s.mediaBridge.EnsureRemoteVideoRelay(uid, streamType)
	} else if !published {
		s.mediaBridge.RemoveRemoteVideoRelay(uid)
	}
	return info
}

func (s *SubscriptionManager) ApplyClientSubscription(req protocol.UpdateSubscription) {
	streamType := toAgoraStreamType(req.VideoQuality)
	for _, uid := range req.RemoteUIDs {
		s.mu.Lock()
		st := s.getOrCreateLocked(uid)
		st.SubAudio = req.SubscribeAudio
		st.SubVideo = req.SubscribeVideo
		if req.VideoQuality != "" {
			st.Quality = req.VideoQuality
		}
		vPub := st.VideoPublished
		aPub := st.AudioPublished
		s.mu.Unlock()

		if req.SubscribeAudio && aPub {
			_ = s.agoraSess.SubscribeAudio(uid)
		} else if !req.SubscribeAudio {
			_ = s.agoraSess.UnsubscribeAudio(uid)
		}

		if req.SubscribeVideo && vPub {
			s.mediaBridge.EnsureRemoteVideoRelay(uid, streamType)
		} else if !req.SubscribeVideo {
			s.mediaBridge.RemoveRemoteVideoRelay(uid)
		}
	}
}

func (s *SubscriptionManager) ApplyTrackSettings(req protocol.UpdateTrackSettings) {
	s.mu.Lock()
	st, ok := s.peers[req.RemoteUID]
	if ok && req.Quality != "" {
		st.Quality = req.Quality
	}
	s.mu.Unlock()

	if req.Disabled || req.Quality == protocol.VideoQualityOff {
		s.mediaBridge.RemoveRemoteVideoRelay(req.RemoteUID)
		return
	}
	s.mediaBridge.EnsureRemoteVideoRelay(req.RemoteUID, toAgoraStreamType(req.Quality))
}

func (s *SubscriptionManager) SnapshotParticipants() []protocol.ParticipantInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]protocol.ParticipantInfo, 0, len(s.peers))
	for _, st := range s.peers {
		out = append(out, toParticipantInfo(st, "ACTIVE"))
	}
	return out
}

func (s *SubscriptionManager) getOrCreateLocked(uid string) *RemotePeerState {
	st, ok := s.peers[uid]
	if !ok {
		st = &RemotePeerState{UID: uid}
		s.peers[uid] = st
	}
	return st
}

func (s *SubscriptionManager) activeSubscribedVideoCountLocked() int {
	n := 0
	for _, p := range s.peers {
		if p.SubVideo && p.VideoPublished {
			n++
		}
	}
	return n
}

func toAgoraStreamType(q protocol.VideoQuality) agora.VideoStreamType {
	if q == protocol.VideoQualityLow {
		return agora.VideoStreamLow
	}
	return agora.VideoStreamHigh
}

func toParticipantInfo(st *RemotePeerState, stateStr string) protocol.ParticipantInfo {
	var tracks []protocol.TrackInfo
	if st.AudioPublished {
		tracks = append(tracks, protocol.TrackInfo{
			SID:   protocol.PackTrackID(st.UID, protocol.TrackTypeAudio),
			Type:  protocol.TrackTypeAudio,
			Muted: st.AudioMuted,
		})
	}
	if st.VideoPublished {
		tracks = append(tracks, protocol.TrackInfo{
			SID:   protocol.PackTrackID(st.UID, protocol.TrackTypeVideo),
			Type:  protocol.TrackTypeVideo,
			Muted: st.VideoMuted,
		})
	}
	return protocol.ParticipantInfo{
		SID:         "RM_" + st.UID,
		UID:         st.UID,
		State:       stateStr,
		Tracks:      tracks,
		IsPublisher: st.AudioPublished || st.VideoPublished,
	}
}
