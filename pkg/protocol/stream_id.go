package protocol

import "strings"

const (
	StreamPrefix = "agora_"
	TrackPrefix  = "tr_"
)

// PackStreamID 借鉴 livekit-server 命名规范，将远端声网 UID 编码进 WebRTC MediaStream.id，
// 使得客户端在触发 subscriberPC.ontrack 时可直接识别该轨道所属的远端 UID。
func PackStreamID(remoteUID string) string {
	return StreamPrefix + remoteUID
}

// UnpackStreamID 从 MediaStream.id 还原远端声网 UID
func UnpackStreamID(streamID string) (string, bool) {
	if !strings.HasPrefix(streamID, StreamPrefix) {
		return "", false
	}
	uid := strings.TrimPrefix(streamID, StreamPrefix)
	return uid, uid != ""
}

// PackTrackID 生成确定性的下行轨道 ID: tr_<remoteUid>_<audio|video>
func PackTrackID(remoteUID string, trackType TrackType) string {
	kind := "video"
	switch trackType {
	case TrackTypeAudio:
		kind = "audio"
	case TrackTypeData:
		kind = "data"
	}
	return TrackPrefix + remoteUID + "_" + kind
}
