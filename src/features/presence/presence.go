// Package presence tracks XMPP resource availability for roster contacts and
// defines the pure policy that maps between XMPP and Matrix presence.
// It is deliberately independent of XML, networking and Matrix types.
package presence

import (
	"sort"
	"strings"
	"unicode/utf8"
)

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

// MatrixAvailability is the presence state learned for the Matrix account
// owner. It uses protocol-neutral values so features need no Matrix import.
type MatrixAvailability string

const (
	MatrixUnknown     MatrixAvailability = ""
	MatrixOnline      MatrixAvailability = "online"
	MatrixUnavailable MatrixAvailability = "unavailable"
	MatrixOffline     MatrixAvailability = "offline"
)

// MatrixState is the last observed presence of one Matrix user.
type MatrixState struct {
	Availability MatrixAvailability
	Status       string
}

// NormalizeMatrixAvailability validates one Matrix presence value.
func NormalizeMatrixAvailability(raw string) MatrixAvailability {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(MatrixOnline):
		return MatrixOnline
	case string(MatrixUnavailable):
		return MatrixUnavailable
	case string(MatrixOffline):
		return MatrixOffline
	default:
		return MatrixUnknown
	}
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
		if matrix.Availability == MatrixUnknown {
			return base
		}
		opts := base
		if status := NormalizeStatus(matrix.Status); status != "" {
			opts.Status = status
		}
		if matrix.Availability == MatrixUnavailable || matrix.Availability == MatrixOffline {
			opts.Show = "away"
		}
		return opts
	}
}

// MatrixPresence is a protocol-neutral Matrix presence value.
type MatrixPresence string

const (
	MatrixPresenceOnline      MatrixPresence = "online"
	MatrixPresenceUnavailable MatrixPresence = "unavailable"
	MatrixPresenceOffline     MatrixPresence = "offline"
)

// MatrixUpdate is the Matrix presence and status derived from one XMPP roster
// contact summary.
type MatrixUpdate struct {
	Presence MatrixPresence
	Status   string
}

// MatrixUpdateFor maps an aggregated XMPP roster summary to Matrix presence.
// Matrix has no distinct away/dnd states, so all non-available XMPP shows map
// to unavailable while the XMPP status text remains visible as status_msg.
func MatrixUpdateFor(summary Summary) MatrixUpdate {
	if !summary.Known || !summary.Online {
		return MatrixUpdate{Presence: MatrixPresenceOffline}
	}
	status := NormalizeStatus(summary.Status)
	switch NormalizeShow(summary.Show) {
	case "away", "xa", "dnd":
		return MatrixUpdate{Presence: MatrixPresenceUnavailable, Status: status}
	default:
		return MatrixUpdate{Presence: MatrixPresenceOnline, Status: status}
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

// Equal reports whether two summaries represent the same availability.
func (s Summary) Equal(other Summary) bool {
	return s == other
}

// Entry is one bare JID snapshot from the tracker.
type Entry struct {
	Bare    string
	Summary Summary
}

type resourceState struct {
	show     string
	status   string
	priority int
}

// Tracker is a bounded in-memory presence table. It is not safe for concurrent
// use; callers serialize access.
type Tracker struct {
	known     map[string]struct{}
	resources map[string]map[string]resourceState
	total     int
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

// NormalizeStatus bounds a status string to valid UTF-8 and MaxStatusBytes.
func NormalizeStatus(status string) string {
	if len(status) > MaxStatusBytes {
		status = status[:MaxStatusBytes]
		for !utf8.ValidString(status) && len(status) > 0 {
			status = status[:len(status)-1]
		}
	}
	return strings.TrimSpace(strings.ToValidUTF8(status, "\uFFFD"))
}

func (t *Tracker) markKnown(bare string) {
	if _, exists := t.known[bare]; exists || len(t.known) < MaxBareJIDs {
		t.known[bare] = struct{}{}
	}
}

// Update applies one presence transition. resource is the resourcepart (empty
// for a bare-JID transition), available is true for available presence and
// false for unavailable/error presence. Unknown show values degrade to the
// default available state and invalid priorities become zero.
func (t *Tracker) Update(bare, resource string, available bool, show, status string, priority int) {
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
	byResource[resource] = resourceState{
		show:     NormalizeShow(show),
		status:   NormalizeStatus(status),
		priority: priority,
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

// Summary selects the highest-priority available resource for a bare JID.
// Equal priorities prefer the resource with the lexicographically smallest
// resourcepart so the result is deterministic.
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
	first := true
	for name, res := range byResource {
		if first || res.priority > out.Priority ||
			(res.priority == out.Priority && name < bestName) {
			first = false
			bestName = name
			out.Priority = res.priority
			out.Show = res.show
			out.Status = res.status
		}
	}
	return out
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
