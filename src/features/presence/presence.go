// Package presence tracks XMPP resource availability for roster contacts and
// defines the pure policy that maps between XMPP and Matrix presence.
// It is deliberately independent of XML, networking and Matrix types.
package presence

import (
	"sort"
	"strings"
	"unicode/utf8"
)

// Bounds on retained presence records and status text.
const (
	MaxBareJIDs    = 2048
	MaxResources   = 4096
	MaxStatusBytes = 512
)

// Mode selects how the bridge advertises the XMPP account's own presence.
type Mode string

const (
	// ModeAuto follows the owning Matrix user's presence. Online keeps the
	// baseline available presence and away always advertises XMPP away.
	ModeAuto   Mode = "auto"
	ModeOnline Mode = "online"
	ModeAway   Mode = "away"
)

// ParseMode parses a user-provided presence mode.
func ParseMode(raw string) (Mode, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(ModeAuto):
		return ModeAuto, true
	case string(ModeOnline):
		return ModeOnline, true
	case string(ModeAway):
		return ModeAway, true
	default:
		return "", false
	}
}

// Options is the raw XMPP presence configuration or an effective update.
type Options struct {
	Show     string
	Status   string
	Priority int
}

// NormalizeOptions bounds and canonicalizes one presence update.
func NormalizeOptions(opts Options) Options {
	if opts.Priority < -128 || opts.Priority > 127 {
		opts.Priority = 0
	}
	return Options{
		Show:     NormalizeShow(opts.Show),
		Status:   NormalizeStatus(opts.Status),
		Priority: opts.Priority,
	}
}

// MatrixPresence is the protocol-neutral Matrix presence value used both for
// the owner's observed presence and for ghost presence updates.
type MatrixPresence string

// Matrix-compatible presence values used for local ghost updates.
const (
	MatrixPresenceUnknown     MatrixPresence = ""
	MatrixPresenceOnline      MatrixPresence = "online"
	MatrixPresenceUnavailable MatrixPresence = "unavailable"
	MatrixPresenceOffline     MatrixPresence = "offline"
)

// NormalizeMatrixPresence validates one Matrix presence value.
func NormalizeMatrixPresence(raw string) MatrixPresence {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(MatrixPresenceOnline):
		return MatrixPresenceOnline
	case string(MatrixPresenceUnavailable):
		return MatrixPresenceUnavailable
	case string(MatrixPresenceOffline):
		return MatrixPresenceOffline
	default:
		return MatrixPresenceUnknown
	}
}

// MatrixState is a Matrix presence value together with its optional status.
type MatrixState struct {
	Presence MatrixPresence
	Status   string
}

// OwnPresence computes the XMPP presence to advertise for the account. Matrix
// offline and unavailable map to an available XMPP stanza with show=away, never
// type=unavailable, so the bridge stream keeps receiving messages.
func OwnPresence(mode Mode, matrix MatrixState, base Options) Options {
	base = NormalizeOptions(base)
	switch mode {
	case ModeAway:
		return Options{Show: "away", Status: base.Status, Priority: base.Priority}
	case ModeOnline:
		return base
	default:
		if matrix.Presence == MatrixPresenceUnknown {
			return base
		}
		opts := base
		if status := NormalizeStatus(matrix.Status); status != "" {
			opts.Status = status
		}
		if matrix.Presence == MatrixPresenceUnavailable || matrix.Presence == MatrixPresenceOffline {
			opts.Show = "away"
		}
		return opts
	}
}

// MatrixStateForSummary maps an aggregated XMPP roster summary to Matrix
// presence. Matrix has no distinct away/dnd states, so all non-available XMPP
// shows map to unavailable while the XMPP status remains visible as status text.
func MatrixStateForSummary(summary Summary) MatrixState {
	if !summary.Known || !summary.Online {
		return MatrixState{Presence: MatrixPresenceOffline}
	}
	status := NormalizeStatus(summary.Status)
	switch NormalizeShow(summary.Show) {
	case "away", "xa", "dnd":
		return MatrixState{Presence: MatrixPresenceUnavailable, Status: status}
	default:
		return MatrixState{Presence: MatrixPresenceOnline, Status: status}
	}
}

// Summary is the aggregate availability of one bare JID.
type Summary struct {
	Known         bool
	Online        bool
	Show          string
	Status        string
	Priority      int
	ResourceCount int
}

// ActivelyAvailable reports whether the summary has an available resource that
// advertises the default (online) or chat show state. Away, xa and dnd remain
// reachable in XMPP, but Matrix clients display them as unavailable.
func (s Summary) ActivelyAvailable() bool {
	if !s.Known || !s.Online {
		return false
	}
	return showActivelyAvailable(s.Show)
}

func showActivelyAvailable(show string) bool {
	switch NormalizeShow(show) {
	case "", "chat":
		return true
	default:
		return false
	}
}

// Entry is one bare JID snapshot from the tracker.
type Entry struct {
	Bare    string
	Summary Summary
}

// resourceState is the normalized XMPP presence advertised by one full JID.
type resourceState struct {
	show     string
	status   string
	nickname string
	priority int
	updated  uint64
}

// Tracker is a bounded in-memory presence table. It is not safe for concurrent
// use; callers serialize access.
type Tracker struct {
	known     map[string]struct{}
	resources map[string]map[string]resourceState
	total     int
	sequence  uint64
}

// New returns an empty presence tracker.
func New() *Tracker {
	return &Tracker{
		known:     make(map[string]struct{}),
		resources: make(map[string]map[string]resourceState),
	}
}

// Reset drops every observed resource and known-contact marker, for example
// after a fresh XMPP session where presence has not been replayed yet.
func (t *Tracker) Reset() {
	if t == nil {
		return
	}
	clear(t.known)
	clear(t.resources)
	t.total = 0
}

// Forget removes a bare JID and all of its resources entirely, so it becomes
// indistinguishable from a contact whose presence has never been observed.
func (t *Tracker) Forget(bare string) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	delete(t.known, bare)
	if byResource, ok := t.resources[bare]; ok {
		t.total -= len(byResource)
		delete(t.resources, bare)
	}
}

// NormalizeShow converts an XMPP show value to its bounded canonical form.
// An absent show is the available state and is represented by the empty string.
func NormalizeShow(show string) string {
	show = strings.ToLower(strings.TrimSpace(show))
	switch show {
	case "away", "xa", "dnd", "chat":
		return show
	default:
		return ""
	}
}

// isXMLChar reports whether r can be safely emitted in an XML 1.0 text node.
// In addition to characters forbidden by XML, invisible C1 controls and the
// BMP noncharacters are excluded because they are not useful presence text.
func isXMLChar(r rune) bool {
	if r == '\t' || r == '\n' || r == '\r' {
		return true
	}
	if r < 0x20 || (r >= 0x7F && r <= 0x9F) {
		return false
	}
	return r <= 0xD7FF || (r >= 0xE000 && r <= 0xFFFD) || (r >= 0x10000 && r <= 0x10FFFF)
}

// NormalizeStatus bounds a status string to valid UTF-8 and MaxStatusBytes.
// Control characters that are not allowed in XML 1.0 are removed so a status
// can never make a presence stanza unencodable. Truncation leaves the result
// valid UTF-8, and replacement of invalid input cannot bypass the byte limit.
func NormalizeStatus(status string) string {
	status = strings.ToValidUTF8(status, "\uFFFD")
	status = strings.Map(func(r rune) rune {
		if isXMLChar(r) {
			return r
		}
		return -1
	}, status)
	status = strings.TrimSpace(status)
	if len(status) > MaxStatusBytes {
		status = status[:MaxStatusBytes]
		for !utf8.ValidString(status) {
			status = status[:len(status)-1]
		}
		status = strings.TrimSpace(status)
	}
	return status
}

func (t *Tracker) markKnown(bare string) {
	if _, exists := t.known[bare]; exists || len(t.known) < MaxBareJIDs {
		t.known[bare] = struct{}{}
	}
}

// Update applies one presence transition. resource is the resourcepart (empty
// for a bare-JID transition), available is true for available presence and
// false for unavailable/error presence. Unknown show values degrade to the
// default available state and invalid priorities become zero. Nickname is an
// already-normalized XEP-0172 display hint.
func (t *Tracker) Update(bare, resource string, available bool, show, status, nickname string, priority int) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	if !available {
		t.remove(bare, resource)
		t.markKnown(bare)
		return
	}
	if priority < -128 || priority > 127 {
		priority = 0
	}
	t.markKnown(bare)
	byResource, ok := t.resources[bare]
	if !ok {
		if len(t.resources) >= MaxBareJIDs || t.total >= MaxResources {
			return
		}
		byResource = make(map[string]resourceState)
		t.resources[bare] = byResource
	}
	if _, exists := byResource[resource]; !exists {
		if t.total >= MaxResources {
			return
		}
		t.total++
	}
	t.sequence++
	byResource[resource] = resourceState{
		show:     NormalizeShow(show),
		status:   NormalizeStatus(status),
		nickname: nickname,
		priority: priority,
		updated:  t.sequence,
	}
}

func (t *Tracker) remove(bare, resource string) {
	byResource := t.resources[bare]
	if byResource == nil {
		return
	}
	if resource != "" {
		if _, exists := byResource[resource]; exists {
			delete(byResource, resource)
			t.total--
		}
		if len(byResource) == 0 {
			delete(t.resources, bare)
		}
		return
	}
	t.total -= len(byResource)
	delete(t.resources, bare)
}

// Summary selects the display state for a bare JID. Actively available
// resources (online or chat) take precedence over away/xa/dnd so a secondary
// away resource cannot hide the client the user is actively using. Within the
// same availability class the most recently updated resource wins, ensuring
// status-message changes propagate even when another resource has a higher
// priority or a lexicographically smaller resourcepart. Priority and then the
// resourcepart break ties for states restored from equal observations.
func (t *Tracker) Summary(bare string) Summary {
	if t == nil || bare == "" {
		return Summary{}
	}
	bare = strings.ToLower(bare)
	_, known := t.known[bare]
	byResource := t.resources[bare]
	if !known && len(byResource) == 0 {
		return Summary{}
	}
	out := Summary{Known: true, Online: len(byResource) > 0, ResourceCount: len(byResource)}
	if !out.Online {
		return out
	}
	bestName := ""
	var best resourceState
	first := true
	for name, res := range byResource {
		if first || resourcePreferred(res, name, best, bestName) {
			first = false
			bestName = name
			best = res
		}
	}
	out.Priority = best.priority
	out.Show = best.show
	out.Status = best.status
	return out
}

func resourcePreferred(candidate resourceState, candidateName string, current resourceState, currentName string) bool {
	candidateActive := showActivelyAvailable(candidate.show)
	currentActive := showActivelyAvailable(current.show)
	if candidateActive != currentActive {
		return candidateActive
	}
	if candidate.updated != current.updated {
		return candidate.updated > current.updated
	}
	if candidate.priority != current.priority {
		return candidate.priority > current.priority
	}
	return candidateName < currentName
}

// AdvertisedNickname returns the nickname from the highest-priority available
// resource that advertises one. Equal priorities prefer the lexicographically
// smallest resourcepart. An empty result means no available resource currently
// advertises a nickname; callers may keep a previously observed value.
func (t *Tracker) AdvertisedNickname(bare string) string {
	if t == nil || bare == "" {
		return ""
	}
	byResource := t.resources[strings.ToLower(bare)]
	if len(byResource) == 0 {
		return ""
	}
	names := make([]string, 0, len(byResource))
	for name, state := range byResource {
		if state.nickname != "" {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	bestName := names[0]
	best := byResource[bestName]
	for _, name := range names[1:] {
		state := byResource[name]
		if state.priority > best.priority {
			bestName, best = name, state
		}
	}
	return best.nickname
}

// Snapshot returns every known bare JID and its current aggregated summary.
// The result is sorted by bare JID for deterministic notification order.
func (t *Tracker) Snapshot() []Entry {
	if t == nil {
		return nil
	}
	known := make(map[string]struct{}, len(t.known)+len(t.resources))
	for bare := range t.known {
		known[bare] = struct{}{}
	}
	for bare := range t.resources {
		known[bare] = struct{}{}
	}
	out := make([]Entry, 0, len(known))
	for bare := range known {
		out = append(out, Entry{Bare: bare, Summary: t.Summary(bare)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Bare < out[j].Bare })
	return out
}
