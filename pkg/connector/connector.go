package connector

import (
	"context"
	"errors"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/configupgrade"
	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

const (
	BroadcastPortalID       networkid.PortalID = "broadcast"
	FeedPortalID            networkid.PortalID = "feed"
	LoginFlowIDEmail        string             = "email"
	LoginFlowIDRefreshToken string             = "refresh_token"
)

type Config struct {
	PollIntervalSeconds int    `yaml:"poll_interval_seconds"`
	InboundMomentsMode  string `yaml:"inbound_moments_mode"`
	FFmpegPath          string `yaml:"ffmpeg_path"`
}

const (
	InboundModeDM   = "dm"
	InboundModeFeed = "feed"
)

const ExampleConfig = `# Polling interval in seconds. Values below 30 use 45 seconds.
poll_interval_seconds: 45
# Where friends' moments appear: "dm" (each friend's direct chat) or "feed" (one shared room).
inbound_moments_mode: dm
# Path to ffmpeg binary for HEVC video moment transcoding (under 6 MB).
ffmpeg_path: ffmpeg`

type UserLoginMetadata struct {
	Archive      archiveProgress `json:"archive,omitzero"`
	UID          string          `json:"uid"`
	RefreshToken string          `json:"refresh_token"`
	SyncToken    string          `json:"sync_token,omitempty"`
	LastFetchMs  int64           `json:"last_fetch_ms,omitempty"`
	BaselineIDs  []string        `json:"baseline_ids,omitempty"`
}

type MessageMetadata struct {
	MomentUID string `json:"moment_uid,omitempty"`
	AuthorUID string `json:"author_uid,omitempty"`
	Caption   string `json:"caption,omitempty"`

	// Only used for the account's own moments that went to all friends.
	IsBroadcast            bool                      `json:"is_broadcast,omitempty"`
	ReactionSummaryEventID id.EventID                `json:"reaction_summary_event_id,omitempty"`
	Reactions              map[string]map[string]int `json:"reactions,omitempty"` // user UID -> emoji -> count
}

type LocketConnector struct {
	br     *bridgev2.Bridge
	Config Config
}

var _ bridgev2.ConfigValidatingNetwork = (*LocketConnector)(nil)

func (lc *LocketConnector) Init(bridge *bridgev2.Bridge) {
	lc.br = bridge
	if proc, ok := bridge.Commands.(*commands.Processor); ok {
		proc.AddHandler(commandSync)
	}
}

func (lc *LocketConnector) Start(ctx context.Context) error {
	return nil
}

func (lc *LocketConnector) ValidateConfig() error {
	switch lc.Config.InboundMomentsMode {
	case "", InboundModeDM, InboundModeFeed:
		return nil
	}
	return errors.New(`network.inbound_moments_mode must be "dm" or "feed"`)
}

func (lc *LocketConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:          "Locket",
		NetworkURL:           "https://locketcamera.com",
		NetworkID:            "locket",
		BeeperBridgeType:     "locket",
		DefaultCommandPrefix: "!locket",
		DefaultPort:          29349,
	}
}

func (lc *LocketConnector) GetBridgeInfoVersion() (info, capabilities int) {
	return 1, 2
}

func (lc *LocketConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{
		// Locket sends no profile change events. GetUserInfo caches, so this is cheap.
		AggressiveUpdateInfo: true,
		Provisioning:         bridgev2.ProvisioningCapabilities{ResolveIdentifier: bridgev2.ResolveIdentifierCapabilities{CreateDM: true, LookupUsername: true, ContactList: true}},
	}
}

func (lc *LocketConnector) GetConfig() (example string, data any, upgrader configupgrade.Upgrader) {
	return ExampleConfig, &lc.Config, configupgrade.SimpleUpgrader(func(helper configupgrade.Helper) {
		helper.Copy(configupgrade.Int, "poll_interval_seconds")
		helper.Copy(configupgrade.Str, "inbound_moments_mode")
		helper.Copy(configupgrade.Str, "ffmpeg_path")
	})
}

func (lc *LocketConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		UserLogin: func() any { return &UserLoginMetadata{} },
		Message:   func() any { return &MessageMetadata{} },
	}
}

func (lc *LocketConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			Name:        l10n.Unlocalized("Email & Password"),
			Description: l10n.Unlocalized("Log in with your Locket email and password."),
			ID:          LoginFlowIDEmail,
		},
		{
			Name:        l10n.Unlocalized("Firebase Refresh Token"),
			Description: l10n.Unlocalized("Log in with a Firebase refresh token (for Apple/Phone SSO accounts)."),
			ID:          LoginFlowIDRefreshToken,
		},
	}
}

func (lc *LocketConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID != LoginFlowIDEmail && flowID != LoginFlowIDRefreshToken {
		return nil, errors.New("unsupported login flow")
	}
	return &LocketLogin{User: user, Connector: lc, FlowID: flowID}, nil
}

func (lc *LocketConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta := login.Metadata.(*UserLoginMetadata)
	if meta.UID != string(login.ID) || meta.RefreshToken == "" {
		return errors.New("invalid Locket login metadata")
	}
	login.Client = newClient(lc, login, locket.Session{UID: meta.UID, RefreshToken: meta.RefreshToken})
	return nil
}

// Retain the feed boundary when reauthenticating the same account.
func (m *UserLoginMetadata) CopyFrom(other any) {
	m.RefreshToken = other.(*UserLoginMetadata).RefreshToken
}
