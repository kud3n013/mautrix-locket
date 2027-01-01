package connector

import (
	"context"
	"fmt"

	"go.mau.fi/mautrix-locket/pkg/locket"
	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

const (
	LoginStepIDRefreshToken = "fi.mau.locket.enter_token"
	LoginStepIDCredentials  = "fi.mau.locket.enter_credentials"
	LoginStepIDComplete     = "fi.mau.locket.complete"
)

type LocketLogin struct {
	User      *bridgev2.User
	Connector *LocketConnector
	FlowID    string
}

var _ bridgev2.LoginProcessUserInput = (*LocketLogin)(nil)

func (ll *LocketLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	if ll.FlowID == LoginFlowIDRefreshToken {
		return &bridgev2.LoginStep{
			Type:         bridgev2.LoginStepTypeUserInput,
			StepID:       LoginStepIDRefreshToken,
			Instructions: l10n.Unlocalized("Enter your Locket Firebase refresh token."),
			UserInputParams: &bridgev2.LoginUserInputParams{
				Fields: []bridgev2.LoginInputDataField{
					{Type: bridgev2.LoginInputFieldTypePassword, ID: "refresh_token", Name: l10n.Unlocalized("Refresh Token")},
				},
			},
		}, nil
	}

	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       LoginStepIDCredentials,
		Instructions: l10n.Unlocalized("Enter your Locket email and password."),
		UserInputParams: &bridgev2.LoginUserInputParams{
			Fields: []bridgev2.LoginInputDataField{
				{Type: bridgev2.LoginInputFieldTypeEmail, ID: "email", Name: l10n.Unlocalized("Email")},
				{Type: bridgev2.LoginInputFieldTypePassword, ID: "password", Name: l10n.Unlocalized("Password")},
			},
		},
	}, nil
}

func (ll *LocketLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	var (
		sess locket.Session
		err  error
	)

	if ll.FlowID == LoginFlowIDRefreshToken {
		api := locket.NewClient(locket.Session{RefreshToken: input["refresh_token"]})
		sess, err = api.RefreshSession(ctx)
	} else {
		api := locket.NewClient(locket.Session{})
		sess, err = api.LoginWithEmail(ctx, input["email"], input["password"])
	}
	if err != nil {
		return nil, fmt.Errorf("locket login failed: %w", err)
	}

	ul, err := ll.User.NewLogin(ctx, &database.UserLogin{
		ID:         networkid.UserLoginID(sess.UID),
		RemoteName: sess.UID,
		Metadata: &UserLoginMetadata{
			UID:          sess.UID,
			RefreshToken: sess.RefreshToken,
		},
	}, &bridgev2.NewLoginParams{LoadUserLogin: func(ctx context.Context, login *bridgev2.UserLogin) error {
		login.Client = newClient(ll.Connector, login, sess)
		return nil
	}})
	if err != nil {
		return nil, err
	}
	ul.Client.Connect(ul.Log.WithContext(ctx))

	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       LoginStepIDComplete,
		Instructions: l10n.Unlocalized("Logged into Locket."),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: ul.ID,
			UserLogin:   ul,
		},
	}, nil
}

func (ll *LocketLogin) Cancel() {}
