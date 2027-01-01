package locket

import "time"

type Session struct {
	UID          string    `json:"uid"`
	IDToken      string    `json:"id_token"`
	RefreshToken string    `json:"refresh_token"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type UserProfile struct {
	UID       string `json:"uid"`
	Username  string `json:"username"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Email     string `json:"email,omitempty"` // own account only
	AvatarURL string `json:"profile_picture_url"`
	// Partial is set on the own profile when Firebase account details could not
	// be fetched, so an empty Email or AvatarURL does not mean it was removed.
	Partial bool `json:"-"`
}

type Moment struct {
	ID           string    `json:"canonical_uid"`
	AuthorUID    string    `json:"user"`
	ThumbnailURL string    `json:"thumbnail_url"`
	VideoURL     string    `json:"video_url,omitempty"`
	Caption      string    `json:"caption,omitempty"`
	CreatedAt    time.Time `json:"date"`
	// Recipients is only set when the feed says the moment went to selected friends.
	Recipients []string `json:"-"`
}

// MomentReaction is one friend's total for one emoji on a moment.
type MomentReaction struct {
	MomentUID string
	UserUID   string
	Emoji     string
	Count     int // >= 1, since Locket supports repeated taps
}

type ChatMessage struct {
	ClientToken string    `json:"client_token,omitempty"`
	ID          string    `json:"id"`
	SenderUID   string    `json:"sender"`
	ReceiverUID string    `json:"receiver"`
	Body        string    `json:"body"`
	MomentUID   string    `json:"moment_uid,omitempty"`
	Timestamp   time.Time `json:"created_at"`

	Reactions []ChatReaction `json:"reactions,omitempty"`
}

// ChatReaction is one emoji of one person's reaction to a DM.
type ChatReaction struct {
	UserUID   string    `json:"sender"`
	Emoji     string    `json:"emoji"`
	Timestamp time.Time `json:"created_at"`
}

type FeedBatch struct {
	Moments   []Moment
	SyncToken string
	LastFetch int64 // unix milliseconds
}

type PostMomentRequest struct {
	ThumbnailURL string
	VideoURL     string
	Caption      string
	Recipients   []string // empty = all friends
}
