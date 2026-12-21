package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking/xep0191"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/messaging"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

const (
	blockRequestTimeout = 10 * time.Second
	blockIQBatchSize    = 50
	maxBlockSyncRetries = 2
)

func (e *Engine) ensureBlocksLoaded(ctx context.Context) error {
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	if e.blocksLoaded {
		return nil
	}
	entries, err := e.store.ListBlockStates(ctx, e.cfg.Account)
	if err != nil {
		return fmt.Errorf("load XMPP block list: %w", err)
	}
	for _, entry := range entries {
		if err := entry.Validate(); err != nil {
			return fmt.Errorf("load XMPP block list: %w", err)
		}
	}
	for _, entry := range entries {
		e.putBlockCacheLocked(entry)
	}
	e.blocksLoaded = true
	return nil
}

func (e *Engine) putBlockCacheLocked(entry blocking.Entry) {
	e.blockVersion++
	e.blocks[entry.JID.String()] = entry
}

func (e *Engine) deleteBlockCacheLocked(jid identity.JID) {
	key := jid.String()
	if _, ok := e.blocks[key]; !ok {
		return
	}
	delete(e.blocks, key)
	e.blockVersion++
}

func (e *Engine) dirtyBlockCount() int {
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	count := 0
	for _, entry := range e.blocks {
		if entry.Dirty {
			count++
		}
	}
	return count
}

func (e *Engine) blockVersionSnapshot() uint64 {
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	return e.blockVersion
}

func (e *Engine) sortedBlockKeysLocked() []string {
	keys := make([]string, 0, len(e.blocks))
	for key := range e.blocks {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (e *Engine) setBlockStateLocked(ctx context.Context, entry blocking.Entry) error {
	if err := entry.Validate(); err != nil {
		return err
	}
	if err := e.store.PutBlockState(ctx, e.cfg.Account, entry); err != nil {
		return fmt.Errorf("persist XMPP block state: %w", err)
	}
	e.putBlockCacheLocked(entry)
	return nil
}

func (e *Engine) deleteBlockStateLocked(ctx context.Context, jid identity.JID) error {
	if err := e.store.DeleteBlockState(ctx, e.cfg.Account, jid); err != nil {
		return fmt.Errorf("delete XMPP block state: %w", err)
	}
	e.deleteBlockCacheLocked(jid)
	return nil
}

// isBlockedLocked checks exact full-JID, bare-JID and domain matches so a
// server block for a domain or resource also applies to its narrower senders.
func (e *Engine) isBlockedLocked(sender identity.JID) bool {
	if sender.IsZero() {
		return false
	}
	candidates := [4]identity.JID{
		sender,
		sender.Bare(),
		{Domain: sender.Domain},
		{Domain: sender.Domain, Resource: sender.Resource},
	}
	for _, candidate := range candidates {
		if candidate.IsZero() {
			continue
		}
		if cached, ok := e.blocks[candidate.String()]; ok && cached.Blocked {
			return true
		}
	}
	return false
}

// IsBlocked reports whether a sender JID is currently blocked for this
// account. A storage failure is returned rather than treated as unblocked.
func (e *Engine) IsBlocked(ctx context.Context, jid identity.JID) (bool, error) {
	if jid.IsZero() {
		return false, nil
	}
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		return false, err
	}
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	return e.isBlockedLocked(jid), nil
}

// PrivateChatBlocked reports whether the real JID of a MUC private-chat
// occupant is blocked. If the room does not disclose the real JID, local
// blocking cannot safely identify the participant.
func (e *Engine) PrivateChatBlocked(ctx context.Context, chat messaging.Chat) (bool, error) {
	if chat.Kind != messaging.ChatPM {
		return false, nil
	}
	occ, ok := e.occupantByID(chat.Peer, chat.OccupantID)
	if !ok || occ.RealJID == nil {
		return false, nil
	}
	return e.IsBlocked(ctx, *occ.RealJID)
}

// SetBlocked persists a block or unblock for a bare XMPP user JID. It applies
// the local policy before returning and wakes the account's background
// XEP-0191 worker to synchronize the durable state. A server that lacks
// XEP-0191, or that is currently offline, never delays or prevents the local
// block.
func (e *Engine) SetBlocked(ctx context.Context, jid identity.JID, block bool) error {
	if jid.IsZero() || jid.Local == "" || !jid.IsBare() {
		return errors.New("blocking requires a bare XMPP user JID")
	}
	jid = jid.Bare()
	if jid.EqualBare(e.cfg.Account.Bare()) {
		return errors.New("cannot block the bridge's own XMPP account")
	}
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		return err
	}

	e.blockNotifyMu.Lock()
	e.blockMu.Lock()
	cached, exists := e.blocks[jid.String()]
	var err error
	changed := false
	switch {
	case block:
		if !exists || !cached.Blocked {
			err = e.setBlockStateLocked(ctx, blocking.Entry{JID: jid, Blocked: true, Dirty: true})
			changed = err == nil
		}
	default:
		if exists && cached.Blocked {
			// A pending unblock tombstone keeps the desired state durable until
			// the server accepts the unblock or reconnect reconciliation proves
			// the entry no longer exists server-side.
			err = e.setBlockStateLocked(ctx, blocking.Entry{JID: jid, Blocked: false, Dirty: true})
			changed = err == nil
		}
	}
	needsSync := changed || (exists && (cached.Dirty || (block && cached.Blocked)))
	if err == nil && !changed {
		e.log.Debug().Str("jid", jid.String()).Bool("blocked", block).Msg("XMPP block entry already has the requested state")
	}
	e.blockMu.Unlock()
	if err == nil && changed {
		change := BlockChange{JID: jid, Blocked: block, Source: BlockSourceMatrix}
		e.notifyBlockChanges(ctx, []BlockChange{change})
	}
	e.blockNotifyMu.Unlock()
	if err != nil {
		return err
	}
	if block && changed {
		e.forgetPresence(ctx, jid)
	}
	if needsSync {
		e.signalBlockSync()
	}
	return nil
}

func (e *Engine) signalBlockSync() {
	select {
	case e.blockWake <- struct{}{}:
	default:
	}
}

func (e *Engine) blockingSupported(ctx context.Context) (bool, error) {
	if e.blockSupportKnown {
		return e.blockSupport, nil
	}
	var lastErr error
	anySuccess := false
	anyError := false
	for _, target := range []string{e.cfg.Account.Domain, e.cfg.Account.Bare().String()} {
		reqCtx, cancel := context.WithTimeout(ctx, blockRequestTimeout)
		resp, err := e.RequestIQ(reqCtx, xmppwire.BuildDiscoInfo(target, randomID("disco-block-")))
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			anyError = true
			if lastErr == nil {
				lastErr = err
			}
			continue
		}
		anySuccess = true
		for _, feature := range xmppwire.DecodeDiscoFeatures(resp) {
			if feature == capabilities.Blocking {
				e.blockSupportKnown, e.blockSupport = true, true
				return true, nil
			}
		}
	}
	if anySuccess && !anyError {
		e.blockSupportKnown, e.blockSupport = true, false
		return false, nil
	}
	if lastErr == nil {
		lastErr = errors.New("no blocking capability response")
	}
	return false, lastErr
}

func (e *Engine) fetchServerBlocklist(ctx context.Context) ([]identity.JID, error) {
	reqCtx, cancel := context.WithTimeout(ctx, blockRequestTimeout)
	defer cancel()
	resp, err := e.RequestIQ(reqCtx, xep0191.BuildBlocklistGet(randomID("blocklist-")))
	if err != nil {
		return nil, fmt.Errorf("request XEP-0191 block list: %w", err)
	}
	jids, err := xep0191.DecodeBlocklist(resp)
	if err != nil {
		return nil, err
	}
	return jids, nil
}

func (e *Engine) sendBlockChanges(ctx context.Context, block bool, jids []identity.JID) error {
	if len(jids) == 0 {
		return nil
	}
	for start := 0; start < len(jids); start += blockIQBatchSize {
		end := start + blockIQBatchSize
		if end > len(jids) {
			end = len(jids)
		}
		chunk := append([]identity.JID(nil), jids[start:end]...)
		id := randomID("block-")
		var req *xmppwire.Element
		if block {
			req = xep0191.BuildBlock(id, chunk)
		} else {
			req = xep0191.BuildUnblock(id, chunk)
		}
		reqCtx, cancel := context.WithTimeout(ctx, blockRequestTimeout)
		_, err := e.RequestIQ(reqCtx, req)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// blockSyncLoop runs for one connection. It reconciles once on connect, even
// when no local rows exist, so blocks created by other XMPP clients while the
// bridge was offline are imported. Local changes wake the same serialized
// worker instead of performing network I/O in the Matrix request.
func (e *Engine) blockSyncLoop(ctx context.Context) {
	e.blockSupportKnown = false
	e.blockSupport = false
	// The initial sync reads current state, so coalesce an already-pending
	// wake from an offline Matrix action into it.
	select {
	case <-e.blockWake:
	default:
	}
	e.syncBlocks(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.blockWake:
			e.syncBlocks(ctx)
		}
	}
}

// syncBlocks reconciles local durable block state with XEP-0191 best effort.
// It runs off the receive loop and is the only place that performs block-list
// network I/O for the account.
func (e *Engine) syncBlocks(ctx context.Context) {
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		if ctx.Err() == nil {
			e.log.Warn().Err(err).Msg("Failed to load XMPP block list")
		}
		return
	}
	if e.connection() == nil {
		return
	}
	supported, err := e.blockingSupported(ctx)
	if err != nil {
		if ctx.Err() == nil {
			dirty := e.dirtyBlockCount()
			logEvent := e.log.Debug()
			if dirty > 0 {
				logEvent = e.log.Warn()
			}
			logEvent.Err(err).Int("pending_changes", dirty).Msg("Could not discover XEP-0191 blocking support")
		}
		return
	}
	if !supported {
		e.log.Debug().Int("pending_changes", e.dirtyBlockCount()).Msg("XMPP server does not advertise XEP-0191 blocking; block list remains local")
		return
	}

	for attempt := 0; attempt < maxBlockSyncRetries; attempt++ {
		if ctx.Err() != nil {
			return
		}
		startVersion := e.blockVersionSnapshot()
		serverJIDs, err := e.fetchServerBlocklist(ctx)
		if err != nil {
			if ctx.Err() == nil {
				dirty := e.dirtyBlockCount()
				logEvent := e.log.Debug()
				if dirty > 0 {
					logEvent = e.log.Warn()
				}
				logEvent.Err(err).Int("pending_changes", dirty).Msg("Failed to fetch XEP-0191 block list; will retry on next block change or reconnect")
			}
			return
		}
		e.blockNotifyMu.Lock()
		e.blockMu.Lock()
		if e.blockVersion != startVersion {
			e.blockMu.Unlock()
			e.blockNotifyMu.Unlock()
			continue
		}
		toBlock, toUnblock, changes, reconcileErr := e.reconcileServerBlocksLocked(ctx, serverJIDs)
		e.blockMu.Unlock()
		if len(changes) > 0 {
			e.notifyBlockChanges(ctx, changes)
		}
		e.blockNotifyMu.Unlock()
		e.clearBlockedRosterPresence(ctx, changes)
		e.log.Debug().Int("server_entries", len(serverJIDs)).Int("local_changes", len(changes)).Bool("to_block", len(toBlock) > 0).Bool("to_unblock", len(toUnblock) > 0).Msg("Reconciled XMPP block list with server")
		if reconcileErr != nil {
			e.log.Warn().Err(reconcileErr).Msg("Failed to reconcile XMPP block list")
			return
		}
		if len(toBlock) > 0 {
			if err := e.sendBlockChanges(ctx, true, toBlock); err != nil {
				if ctx.Err() == nil {
					e.log.Warn().Err(err).Int("count", len(toBlock)).Msg("Failed to synchronize pending XMPP blocks; will retry")
				}
				return
			}
			e.confirmBlockChanges(ctx, true, toBlock)
			e.log.Info().Int("count", len(toBlock)).Msg("Synchronized pending XMPP blocks with the server")
		}
		if len(toUnblock) > 0 {
			if err := e.sendBlockChanges(ctx, false, toUnblock); err != nil {
				if ctx.Err() == nil {
					e.log.Warn().Err(err).Int("count", len(toUnblock)).Msg("Failed to synchronize pending XMPP unblocks; will retry")
				}
				return
			}
			e.confirmBlockChanges(ctx, false, toUnblock)
			e.log.Info().Int("count", len(toUnblock)).Msg("Synchronized pending XMPP unblocks with the server")
		}
		return
	}
	e.log.Debug().Msg("XMPP block list changed repeatedly during sync; will retry")
}

func (e *Engine) reconcileServerBlocksLocked(ctx context.Context, serverJIDs []identity.JID) (toBlock, toUnblock []identity.JID, changes []BlockChange, err error) {
	server := make(map[string]identity.JID, len(serverJIDs))
	for _, jid := range serverJIDs {
		server[jid.String()] = jid
	}

	// Server entries that are not local are blocks made by another client;
	// import them clean. Existing dirty blocks are confirmed by the server.
	for key, jid := range server {
		cached, exists := e.blocks[key]
		if !exists {
			entry := blocking.Entry{JID: jid, Blocked: true, Dirty: false}
			if putErr := e.setBlockStateLocked(ctx, entry); putErr != nil {
				return nil, nil, changes, putErr
			}
			changes = append(changes, BlockChange{JID: jid, Blocked: true, Source: BlockSourceReconcile})
			continue
		}
		if cached.Blocked && cached.Dirty {
			entry := cached
			entry.Dirty = false
			if putErr := e.setBlockStateLocked(ctx, entry); putErr != nil {
				return nil, nil, changes, putErr
			}
		}
	}

	// Clean local blocks absent from the server were unblocked by another
	// client. Pending dirty unblocks are handled below.
	for _, key := range e.sortedBlockKeysLocked() {
		cached, exists := e.blocks[key]
		if !exists || !cached.Blocked || cached.Dirty {
			continue
		}
		if _, onServer := server[key]; !onServer {
			if delErr := e.deleteBlockStateLocked(ctx, cached.JID); delErr != nil {
				return toBlock, toUnblock, changes, delErr
			}
			changes = append(changes, BlockChange{JID: cached.JID, Blocked: false, Source: BlockSourceReconcile})
		}
	}

	// Collect still-pending local changes. A pending unblock that the server
	// no longer has needs no network request and can be dropped immediately.
	for _, key := range e.sortedBlockKeysLocked() {
		cached, exists := e.blocks[key]
		if !exists || !cached.Dirty {
			continue
		}
		_, onServer := server[key]
		if cached.Blocked {
			if onServer {
				entry := cached
				entry.Dirty = false
				if putErr := e.setBlockStateLocked(ctx, entry); putErr != nil {
					return toBlock, toUnblock, changes, putErr
				}
			} else {
				toBlock = append(toBlock, cached.JID)
			}
			continue
		}
		if !onServer {
			if delErr := e.deleteBlockStateLocked(ctx, cached.JID); delErr != nil {
				return toBlock, toUnblock, changes, delErr
			}
		} else {
			toUnblock = append(toUnblock, cached.JID)
		}
	}
	sort.Slice(toBlock, func(i, j int) bool { return toBlock[i].String() < toBlock[j].String() })
	sort.Slice(toUnblock, func(i, j int) bool { return toUnblock[i].String() < toUnblock[j].String() })
	return toBlock, toUnblock, changes, nil
}

func (e *Engine) confirmBlockChanges(ctx context.Context, block bool, jids []identity.JID) {
	e.blockNotifyMu.Lock()
	defer e.blockNotifyMu.Unlock()
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	for _, jid := range jids {
		key := jid.String()
		cached, exists := e.blocks[key]
		if !exists {
			continue
		}
		if block {
			if !cached.Blocked || !cached.Dirty {
				continue
			}
			entry := cached
			entry.Dirty = false
			if err := e.setBlockStateLocked(ctx, entry); err != nil {
				e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to mark synchronized XMPP block clean")
			}
		} else {
			if cached.Blocked || !cached.Dirty {
				continue
			}
			if err := e.deleteBlockStateLocked(ctx, jid); err != nil {
				e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to clear synchronized XMPP unblock")
			}
		}
	}
}

// clearBlockedRosterPresence removes cached availability for cached bare JIDs
// that a newly imported block now covers. Exact, bare, resource and domain
// block entries are all evaluated through the same effective block check.
func (e *Engine) clearBlockedRosterPresence(ctx context.Context, changes []BlockChange) {
	blockedAdded := false
	for _, change := range changes {
		if change.Blocked {
			blockedAdded = true
			break
		}
	}
	if !blockedAdded {
		return
	}
	e.presenceMu.Lock()
	entries := e.presence.Snapshot()
	e.presenceMu.Unlock()
	for _, entry := range entries {
		jid, err := identity.ParseJID(entry.Bare)
		if err != nil {
			continue
		}
		e.blockMu.Lock()
		blocked := e.isBlockedLocked(jid)
		e.blockMu.Unlock()
		if blocked {
			e.forgetPresence(ctx, jid)
		}
	}
}

// notifyBlockChanges delivers state changes in mutation order. The caller
// holds blockNotifyMu; callbacks are expected to enqueue their work rather
// than perform network I/O, so the receive loop never waits on Matrix.
func (e *Engine) notifyBlockChanges(ctx context.Context, changes []BlockChange) {
	if len(changes) == 0 {
		return
	}
	if len(changes) == 1 {
		change := changes[0]
		e.log.Debug().Str("jid", change.JID.String()).Bool("blocked", change.Blocked).Str("source", change.Source).Msg("XMPP block entry changed")
	} else {
		added, removed := 0, 0
		for _, change := range changes {
			if change.Blocked {
				added++
			} else {
				removed++
			}
		}
		e.log.Debug().Int("added", added).Int("removed", removed).Str("source", changes[0].Source).Msg("XMPP block entries changed")
	}
	sink, ok := e.sink.(BlocklistSink)
	if !ok {
		return
	}
	notifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := sink.HandleBlocklistChanges(notifyCtx, changes); err != nil {
		e.log.Warn().Err(err).Int("count", len(changes)).Msg("Failed to update Matrix block state and notify user")
	}
}

func (e *Engine) validBlockingPushSender(raw string) bool {
	if raw == "" {
		// XEP-0191 §3.3 allows server-generated pushes without a from
		// attribute; RFC 6120 §8.1.2.1 rule 4 treats that as the account.
		return true
	}
	from, err := identity.ParseJID(raw)
	if err != nil || !from.IsBare() {
		return false
	}
	account := e.cfg.Account.Bare()
	if from.EqualBare(account) {
		return true
	}
	return from.Local == "" && from.Domain == account.Domain
}

// handleBlockingIQ processes server-originated XEP-0191 block/unblock pushes.
// It returns true when the IQ was a blocking push (valid or malformed) so the
// caller does not route it through the generic IQ request table. State changes
// and their notifications are serialized with reconciliation and Matrix
// actions; the callback only queues Matrix work.
func (e *Engine) handleBlockingIQ(ctx context.Context, conn Connection, stanza *xmppwire.Element) bool {
	if stanza == nil || stanza.Name.Local != "iq" || stanza.Attr("type") != "set" {
		return false
	}
	push, handled, err := xep0191.DecodeBlockingPush(stanza)
	if !handled {
		return false
	}
	reqID := stanza.Attr("id")
	if reqID == "" {
		e.log.Warn().Msg("Ignoring XEP-0191 push IQ without an id")
		return true
	}
	sendError := func(errType, condition string) {
		if sendErr := conn.Send(ctx, xmppwire.BuildIQError(stanza, errType, condition)); sendErr != nil {
			e.log.Debug().Err(sendErr).Msg("Failed to send XEP-0191 push error response")
		}
	}
	if err != nil {
		e.log.Warn().Err(err).Msg("Ignoring malformed XEP-0191 blocking push")
		sendError("modify", "bad-request")
		return true
	}
	if !e.validBlockingPushSender(stanza.Attr("from")) {
		e.log.Warn().Str("from", stanza.Attr("from")).Msg("Rejected XEP-0191 push from unexpected sender")
		sendError("auth", "not-authorized")
		return true
	}
	if loadErr := e.ensureBlocksLoaded(ctx); loadErr != nil {
		e.log.Warn().Err(loadErr).Msg("Failed to load XMPP block list for server push")
		sendError("cancel", "internal-server-error")
		return true
	}

	e.blockNotifyMu.Lock()
	changes, conflict, applyErr := e.applyBlockingPushLocked(ctx, push)
	if len(changes) > 0 {
		e.notifyBlockChanges(ctx, changes)
	}
	e.blockNotifyMu.Unlock()
	e.clearBlockedRosterPresence(ctx, changes)
	if conflict {
		// A push raced a still-pending local operation. Wake reconciliation so
		// the final server state is applied after the pending operation settles.
		e.signalBlockSync()
	}
	if applyErr != nil {
		e.log.Warn().Err(applyErr).Msg("Failed to persist XEP-0191 block change")
		sendError("cancel", "internal-server-error")
		return true
	}
	if sendErr := conn.Send(ctx, xmppwire.BuildIQResult(stanza)); sendErr != nil {
		e.log.Debug().Err(sendErr).Msg("Failed to acknowledge XEP-0191 blocking push")
	}
	return true
}

// applyBlockingPushLocked applies one validated push. The caller holds
// blockNotifyMu; blockMu protects the cache during the mutation.
func (e *Engine) applyBlockingPushLocked(ctx context.Context, push *xep0191.BlockingPush) ([]BlockChange, bool, error) {
	if push == nil {
		return nil, false, errors.New("nil blocking push")
	}
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	var changes []BlockChange
	conflict := false
	if push.All {
		// XEP-0191 §3.5: an empty <unblock/> means the server cleared the
		// whole list. Preserve locally desired dirty blocks for the sync
		// worker, but remove synchronized server entries and notify Matrix.
		for key, cached := range e.blocks {
			if cached.Blocked && cached.Dirty {
				conflict = true
				continue
			}
			if err := e.deleteBlockStateLocked(ctx, cached.JID); err != nil {
				return changes, conflict, err
			}
			if cached.Blocked {
				changes = append(changes, BlockChange{JID: cached.JID, Blocked: false, Source: BlockSourcePush})
			}
			_ = key
		}
		return changes, conflict, nil
	}
	for _, jid := range push.JIDs {
		key := jid.String()
		cached, exists := e.blocks[key]
		if push.Block {
			if !exists {
				entry := blocking.Entry{JID: jid, Blocked: true}
				if err := e.setBlockStateLocked(ctx, entry); err != nil {
					return changes, conflict, err
				}
				changes = append(changes, BlockChange{JID: jid, Blocked: true, Source: BlockSourcePush})
			} else if cached.Blocked && cached.Dirty {
				entry := cached
				entry.Dirty = false
				if err := e.setBlockStateLocked(ctx, entry); err != nil {
					return changes, conflict, err
				}
			} else if !cached.Blocked {
				// A pending unblock tombstone records the local user's newer
				// desired state. Keep it until the sync worker confirms which
				// side wins, then reconcile against the server.
				conflict = true
			}
			continue
		}
		if !exists {
			continue
		}
		if cached.Blocked && cached.Dirty {
			conflict = true
			continue
		}
		if err := e.deleteBlockStateLocked(ctx, jid); err != nil {
			return changes, conflict, err
		}
		if cached.Blocked {
			changes = append(changes, BlockChange{JID: jid, Blocked: false, Source: BlockSourcePush})
		}
	}
	return changes, conflict, nil
}
