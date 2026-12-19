package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/blocking"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/capabilities"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/features/identity"
	"github.com/mautrix-xmpp/mautrix-xmpp/src/xmppwire"
)

const (
	blockRequestTimeout = 10 * time.Second
	blockIQBatchSize    = 50
	maxBlockSyncRetries = 2
)

type blockChange struct {
	jid     identity.JID
	blocked bool
}

// ensureBlocksLoaded fills the in-memory block cache once. The cache is
// protected by blockMu and is never loaded while a network operation is in
// progress under that lock.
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

func (e *Engine) hasBlockStates() bool {
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	return len(e.blocks) > 0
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
	candidates := [3]identity.JID{
		sender,
		sender.Bare(),
		{Domain: sender.Domain},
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

// SetBlocked persists a block or unblock for a bare XMPP user JID and
// best-effort synchronizes it with XEP-0191 when the connected server
// advertises blocking. Local enforcement is applied even when the account is
// offline or the server does not support XEP-0191; dirty state is retried on
// the next reconnect.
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

	e.blockNetMu.Lock()
	defer e.blockNetMu.Unlock()

	desired := blocking.Entry{JID: jid, Blocked: block, Dirty: true}
	e.blockMu.Lock()
	err := e.setBlockStateLocked(ctx, desired)
	e.blockMu.Unlock()
	if err != nil {
		return err
	}
	if e.connection() == nil {
		return nil
	}
	supported, err := e.blockingSupported(ctx)
	if err != nil {
		if ctx.Err() == nil {
			e.log.Debug().Err(err).Str("jid", jid.String()).Msg("Could not determine XEP-0191 blocking support; keeping local block state for retry")
		}
		return nil
	}
	if !supported {
		e.log.Debug().Bool("block", block).Str("jid", jid.String()).Msg("XMPP server does not advertise XEP-0191 blocking; enforcing block locally")
		return nil
	}
	if err := e.sendBlockChanges(ctx, block, []identity.JID{jid}); err != nil {
		if ctx.Err() == nil {
			e.log.Warn().Err(err).Bool("block", block).Str("jid", jid.String()).Msg("Failed to synchronize XMPP block state; keeping local state for retry")
		}
		return nil
	}

	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	if block {
		if err := e.setBlockStateLocked(ctx, blocking.Entry{JID: jid, Blocked: true, Dirty: false}); err != nil {
			e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to mark synchronized XMPP block clean; it will be retried")
		}
	} else if err := e.deleteBlockStateLocked(ctx, jid); err != nil {
		e.log.Warn().Err(err).Str("jid", jid.String()).Msg("Failed to clear synchronized XMPP unblock; it will be retried")
	}
	return nil
}

func (e *Engine) blockingSupported(ctx context.Context) (bool, error) {
	var lastErr error
	anySuccess := false
	for _, target := range []string{e.cfg.Account.Domain, e.cfg.Account.Bare().String()} {
		reqCtx, cancel := context.WithTimeout(ctx, blockRequestTimeout)
		resp, err := e.RequestIQ(reqCtx, xmppwire.BuildDiscoInfo(target, randomID("disco-block-")))
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if lastErr == nil {
				lastErr = err
			}
			continue
		}
		anySuccess = true
		for _, feature := range xmppwire.DecodeDiscoFeatures(resp) {
			if feature == capabilities.Blocking {
				return true, nil
			}
		}
	}
	if anySuccess {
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
	resp, err := e.RequestIQ(reqCtx, xmppwire.BuildBlocklistGet(randomID("blocklist-")))
	if err != nil {
		return nil, fmt.Errorf("request XEP-0191 block list: %w", err)
	}
	jids, err := xmppwire.DecodeBlocklist(resp)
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
			req = xmppwire.BuildBlock(id, chunk)
		} else {
			req = xmppwire.BuildUnblock(id, chunk)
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

// syncBlocks reconciles the durable local block list with the server after a
// connection is established. It is only invoked when local state exists, so
// accounts that never blocked anyone do not generate background traffic.
func (e *Engine) syncBlocks(ctx context.Context) {
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		if ctx.Err() == nil {
			e.log.Warn().Err(err).Msg("Failed to load XMPP block list")
		}
		return
	}
	if !e.hasBlockStates() {
		return
	}
	e.blockNetMu.Lock()
	defer e.blockNetMu.Unlock()
	if !e.hasBlockStates() || e.connection() == nil {
		return
	}
	supported, err := e.blockingSupported(ctx)
	if err != nil {
		if ctx.Err() == nil {
			e.log.Debug().Err(err).Msg("Could not discover XEP-0191 blocking support during connect")
		}
		return
	}
	if !supported {
		e.log.Debug().Msg("XMPP server does not advertise XEP-0191 blocking; block list remains local")
		return
	}

	for attempt := 0; attempt < maxBlockSyncRetries; attempt++ {
		startVersion := e.blockVersionSnapshot()
		serverJIDs, err := e.fetchServerBlocklist(ctx)
		if err != nil {
			if ctx.Err() == nil {
				e.log.Debug().Err(err).Msg("Failed to fetch XEP-0191 block list")
			}
			return
		}
		e.blockMu.Lock()
		if e.blockVersion != startVersion {
			e.blockMu.Unlock()
			continue
		}
		toBlock, toUnblock, changes, reconcileErr := e.reconcileServerBlocksLocked(ctx, serverJIDs)
		e.blockMu.Unlock()
		e.notifyBlockChanges(ctx, changes)
		if reconcileErr != nil {
			e.log.Warn().Err(reconcileErr).Msg("Failed to reconcile XMPP block list")
			return
		}
		if len(toBlock) > 0 {
			if err := e.sendBlockChanges(ctx, true, toBlock); err != nil {
				if ctx.Err() == nil {
					e.log.Debug().Err(err).Int("count", len(toBlock)).Msg("Failed to synchronize pending XMPP blocks")
				}
			} else {
				e.confirmBlockChanges(ctx, true, toBlock)
			}
		}
		if len(toUnblock) > 0 {
			if err := e.sendBlockChanges(ctx, false, toUnblock); err != nil {
				if ctx.Err() == nil {
					e.log.Debug().Err(err).Int("count", len(toUnblock)).Msg("Failed to synchronize pending XMPP unblocks")
				}
			} else {
				e.confirmBlockChanges(ctx, false, toUnblock)
			}
		}
		return
	}
	e.log.Debug().Msg("XMPP block list changed repeatedly during sync; will retry on reconnect")
}

func (e *Engine) reconcileServerBlocksLocked(ctx context.Context, serverJIDs []identity.JID) (toBlock, toUnblock []identity.JID, changes []blockChange, err error) {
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
			changes = append(changes, blockChange{jid: jid, blocked: true})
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
			changes = append(changes, blockChange{jid: cached.JID, blocked: false})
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

func (e *Engine) notifyBlockChanges(ctx context.Context, changes []blockChange) {
	if len(changes) == 0 {
		return
	}
	sink, ok := e.sink.(BlocklistSink)
	if !ok {
		return
	}
	for _, change := range changes {
		if err := sink.HandleBlocklistChange(ctx, change.jid, change.blocked); err != nil && ctx.Err() == nil {
			e.log.Warn().Err(err).Str("jid", change.jid.String()).Bool("blocked", change.blocked).Msg("Failed to update Matrix portal block state")
		}
	}
}

func (e *Engine) validBlockingPushSender(raw string) bool {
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
// caller does not route it through the generic IQ request table. All replies
// bypass the generic IQ request table and are sent only after the state update.
func (e *Engine) handleBlockingIQ(ctx context.Context, conn Connection, stanza *xmppwire.Element) bool {
	if stanza == nil || stanza.Name.Local != "iq" || stanza.Attr("type") != "set" {
		return false
	}
	push, handled, err := xmppwire.DecodeBlockingPush(stanza)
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
	changes, applyErr := e.applyBlockingPush(ctx, push)
	if applyErr != nil {
		e.notifyBlockChanges(ctx, changes)
		e.log.Warn().Err(applyErr).Msg("Failed to persist XEP-0191 block change")
		sendError("cancel", "internal-server-error")
		return true
	}
	if sendErr := conn.Send(ctx, xmppwire.BuildIQResult(stanza)); sendErr != nil {
		e.log.Debug().Err(sendErr).Msg("Failed to acknowledge XEP-0191 blocking push")
	}
	e.notifyBlockChanges(ctx, changes)
	return true
}

func (e *Engine) applyBlockingPush(ctx context.Context, push *xmppwire.BlockingPush) ([]blockChange, error) {
	if push == nil {
		return nil, errors.New("nil blocking push")
	}
	if err := e.ensureBlocksLoaded(ctx); err != nil {
		return nil, err
	}
	e.blockMu.Lock()
	defer e.blockMu.Unlock()
	var changes []blockChange
	for _, jid := range push.JIDs {
		key := jid.String()
		cached, exists := e.blocks[key]
		if push.Block {
			if !exists {
				entry := blocking.Entry{JID: jid, Blocked: true}
				if err := e.setBlockStateLocked(ctx, entry); err != nil {
					return changes, err
				}
				changes = append(changes, blockChange{jid: jid, blocked: true})
			} else if cached.Blocked && cached.Dirty {
				entry := cached
				entry.Dirty = false
				if err := e.setBlockStateLocked(ctx, entry); err != nil {
					return changes, err
				}
			}
			// A pending unblock tombstone records the local user's newer
			// desired state; keep it dirty so reconnect synchronization applies it.
			continue
		}
		if !exists || (cached.Blocked && cached.Dirty) {
			// A pending local block has not been confirmed yet; keep it dirty.
			continue
		}
		if err := e.deleteBlockStateLocked(ctx, jid); err != nil {
			return changes, err
		}
		if cached.Blocked {
			changes = append(changes, blockChange{jid: jid, blocked: false})
		}
	}
	return changes, nil
}
