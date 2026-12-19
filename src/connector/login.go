package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
)

const (
	loginFlowPassword   = "password"
	loginStepIDPassword = "fi.mau.xmpp.login.password"
	loginStepIDComplete = "fi.mau.xmpp.login.complete"
)

func (c *Connector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{{
		ID:          loginFlowPassword,
		Name:        l10n.Unlocalized("XMPP account"),
		Description: l10n.Unlocalized("Log in with the JID, nickname and password of an XMPP account"),
	}}
}

func (c *Connector) CreateLogin(_ context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID != loginFlowPassword {
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	return &passwordLogin{conn: c, user: user}, nil
}

type passwordLogin struct {
	conn *Connector
	user *bridgev2.User
}

var _ bridgev2.LoginProcessUserInput = (*passwordLogin)(nil)

func (p *passwordLogin) Start(_ context.Context) (*bridgev2.LoginStep, error) {
	return passwordStep(), nil
}

func (p *passwordLogin) Cancel() {}

func passwordStep() *bridgev2.LoginStep {
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       loginStepIDPassword,
		Instructions: l10n.Unlocalized("Enter the JID, group chat nickname and password of the XMPP account to connect. The bridge will use this account to send and receive messages as you."),
		UserInputParams: &bridgev2.LoginUserInputParams{
			Fields: []bridgev2.LoginInputDataField{
				{
					Type:        bridgev2.LoginInputFieldTypeUsername,
					ID:          "jid",
					Name:        l10n.Unlocalized("XMPP address"),
					Description: l10n.Unlocalized("A bare JID such as alice@example.org. Do not include a resource."),
					Placeholder: l10n.Unlocalized("alice@example.org"),
				},
				{
					Type:        bridgev2.LoginInputFieldTypeUsername,
					ID:          "muc_nick",
					Name:        l10n.Unlocalized("Group chat nickname"),
					Description: l10n.Unlocalized("Nickname used in XMPP MUC rooms. Enter `-` to use the JID localpart."),
					Placeholder: l10n.Unlocalized("alice"),
					Validate:    validateLoginMUCNickField,
				},
				{
					Type:        bridgev2.LoginInputFieldTypePassword,
					ID:          "password",
					Name:        l10n.Unlocalized("Password"),
					Description: l10n.Unlocalized("Used to log in as this XMPP account. It is encrypted before storage."),
				},
			},
		},
	}
}

func validateLoginInput(input map[string]string) (identity.JID, string, error) {
	account, err := parseChatJID(input["jid"])
	if err != nil {
		return identity.JID{}, "", errors.New("enter a bare XMPP address such as alice@example.org")
	}
	password := input["password"]
	if password == "" {
		return identity.JID{}, "", errors.New("enter the XMPP password")
	}
	if len(password) > 4096 {
		return identity.JID{}, "", errors.New("password is too long")
	}
	return account, password, nil
}

func loginAAD(account identity.JID) []byte {
	return []byte("xmpp-login:" + account.Bare().String())
}

func (p *passwordLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	account, password, err := validateLoginInput(input)
	if err != nil {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", err.Error()))
	}
	mucNick, err := resolveLoginMUCNick(input["muc_nick"], account)
	if err != nil {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("%s", err.Error()))
	}
	// Clear the password from the request map as soon as it has been copied.
	input["password"] = ""
	if p.conn.box == nil {
		return nil, errors.New("credential encryption is not initialized")
	}
	probe := p.conn.probeXMPP
	if p.conn.probeXMPPFunc != nil {
		probe = p.conn.probeXMPPFunc
	}
	if err := probe(ctx, account.String(), password); err != nil {
		if p.conn.br != nil {
			p.conn.br.Log.Warn().Err(err).Str("account", account.String()).Msg("XMPP login probe failed")
		}
		// Do not return the underlying error verbatim: servers sometimes echo
		// the attempted username and clients may display the text to others.
		return nil, bridgev2.RespError(mautrix.MForbidden.WithMessage("XMPP authentication failed"))
	}
	sealed, err := p.conn.box.Seal([]byte(password), loginAAD(account))
	if err != nil {
		return nil, fmt.Errorf("encrypt XMPP password: %w", err)
	}
	password = ""
	loginID := networkid.UserLoginID(identity.AccountID(account))
	ul, err := p.user.NewLogin(ctx, &database.UserLogin{
		ID:         loginID,
		RemoteName: account.Bare().String(),
		Metadata:   &UserLoginMetadata{Password: sealed, MUCNick: mucNick, LifecycleID: randomConnectorToken("login")},
	}, &bridgev2.NewLoginParams{
		DeleteOnConflict:  false,
		DontReuseExisting: false,
	})
	if err != nil {
		return nil, fmt.Errorf("save XMPP login: %w", err)
	}
	client, ok := ul.Client.(*XMPPClient)
	if ok {
		if p.conn.connectLogin != nil {
			p.conn.connectLogin(client)
		} else {
			go client.Connect(context.Background())
		}
	}
	p.conn.ensurePersonalSpace(p.conn.br.BackgroundCtx, ul)
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       loginStepIDComplete,
		Instructions: l10n.Unlocalized("XMPP account connected: " + account.String()),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: ul.ID,
			UserLogin:   ul,
		},
	}, nil
}

func validateLoginMUCNickField(input string) (string, error) {
	nick := strings.TrimSpace(input)
	if nick == "" {
		return "", errors.New("enter a nickname or - to use the JID localpart")
	}
	if nick == "-" {
		return nick, nil
	}
	if err := checkMUCNick(nick); err != nil {
		return "", err
	}
	return nick, nil
}

func resolveLoginMUCNick(input string, account identity.JID) (string, error) {
	nick, err := validateLoginMUCNickField(input)
	if err != nil || nick != "-" {
		return nick, err
	}
	return normalizeMUCNick("", account)
}

func normalizeMUCNick(input string, account identity.JID) (string, error) {
	nick := strings.TrimSpace(input)
	if nick == "" {
		nick = account.Local
	}
	if err := checkMUCNick(nick); err != nil {
		return "", err
	}
	return nick, nil
}

func checkMUCNick(nick string) error {
	if nick == "" || len(nick) > 64 {
		return errors.New("nickname must be between 1 and 64 characters")
	}
	for _, r := range nick {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == '/' {
			return errors.New("nickname cannot contain spaces, slashes or control characters")
		}
	}
	return nil
}
