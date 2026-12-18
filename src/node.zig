//! Core Raft consensus node with cluster membership changes (§6).

const std = @import("std");
const types = @import("types.zig");
const rpc = @import("rpc.zig");
const config_mod = @import("config.zig");
const log_mod = @import("log.zig");
const sm_iface = @import("state_machine.zig");
const storage_iface = @import("storage.zig");

const ServerId = types.ServerId;
const Term = types.Term;
const LogIndex = types.LogIndex;
const Role = types.Role;
const ClusterConfig = types.ClusterConfig;
const Config = config_mod.Config;
const Storage = storage_iface.Storage;
const StateMachine = sm_iface.StateMachine;

pub fn Node(comptime SM: type, comptime ST: type) type {
    return struct {
        const Self = @This();
        const LogType = log_mod.Log(ST);
        const StorageType = Storage(ST);

        allocator: std.mem.Allocator,
        config: Config,
        log: *LogType,
        state_machine: StateMachine(SM),
        storage: StorageType,

        current_term: Term = 0,
        voted_for: ?ServerId = null,
        commit_index: LogIndex = 0,
        last_applied: LogIndex = 0,
        role: Role = .follower,

        /// Snapshot index/term — loaded from storage, updated on compact.
        snapshot_index: LogIndex = 0,
        snapshot_term: Term = 0,

        // ---- Cluster membership (§6) ----
        /// The currently effective (committed) cluster config.
        active_config: ClusterConfig = ClusterConfig{ .servers = &.{} },
        /// During joint consensus, the new config being phased in (C_new).
        joint_config: ?ClusterConfig = null,
        /// Log index at which `active_config` was committed.
        active_config_index: LogIndex = 0,
        /// Log index of the C_old,new (joint) config entry, or 0 if not in joint consensus.
        joint_config_index: LogIndex = 0,

        /// Voters that have granted a vote in the current real election.
        votes_received: std.AutoHashMapUnmanaged(ServerId, void) = .empty,
        /// Voters that have granted a pre-vote in the current pre-election round.
        pre_votes_received: std.AutoHashMapUnmanaged(ServerId, void) = .empty,

        // ---- ReadIndex quorum confirmation (§8) ----
        /// Commit index of the most recent ReadIndex call.
        pending_read_commit: LogIndex = 0,
        /// Monotonically increasing round number for each ReadIndex call.
        pending_read_round: u64 = 1,
        /// Highest read round confirmed by a quorum of heartbeat responses.
        confirmed_read_round: u64 = 0,
        /// Bitmask of peers that have responded during the current read round.
        /// Indexed by position in `peer_ids`; protects against duplicate responses.
        read_response_mask: u64 = 0,
        /// How many peer responses are needed for quorum (quorum - 1, excluding self).
        responses_needed_for_read: usize = 0,
        /// Cached serialized active config to avoid re-allocating on every heartbeat.
        cached_config: []u8 = &.{},
        next_index: []LogIndex = &.{},
        match_index: []LogIndex = &.{},
        /// Per-peer snapshot send offset (0 = not started, snap_len = done).
        snapshot_offset: []u64 = &.{},
        /// Parallel to next_index/match_index: server IDs in current peer set.
        peer_ids: []ServerId = &.{},

        // ---- Snapshot receive (chunked transfer, §7) ----
        /// Buffer for accumulating snapshot chunks on the follower.
        snapshot_recv_buf: []u8 = &.{},
        /// Bytes received so far into snapshot_recv_buf.
        snapshot_recv_offset: u64 = 0,
        /// Leader ID for the current in-progress snapshot receive.
        snapshot_recv_leader: ServerId = 0,
        /// Last included index from the first chunk of the current snapshot.
        snapshot_recv_last_index: LogIndex = 0,
        /// Last included term from the first chunk of the current snapshot.
        snapshot_recv_last_term: Term = 0,

        // ---- Quorum tracking (leader step-down, §5.2) ----
        /// Timestamp of the last time the leader confirmed quorum via peer responses.
        last_quorum_ns: u64 = 0,
        /// Bitmask tracking which peers have responded since last quorum confirmation.
        quorum_peer_mask: u64 = 0,

        // ---- Leader identity ----
        /// The current leader's server ID (null if unknown).
        current_leader: ?ServerId = null,

        last_heartbeat_ns: u64 = 0,
        election_start_ns: u64 = 0,
        election_timeout_ns: u64 = 0,

        rng: std.Random.DefaultPrng,

        send_append_entries: ?*const fn (peer: ServerId, req: rpc.AppendEntriesRequest) void = null,
        send_request_vote: ?*const fn (peer: ServerId, req: rpc.RequestVoteRequest) void = null,
        send_pre_vote: ?*const fn (peer: ServerId, req: rpc.PreVoteRequest) void = null,
        send_install_snapshot: ?*const fn (peer: ServerId, req: rpc.InstallSnapshotRequest) void = null,

        // ===================================================================
        // Init
        // ===================================================================

        pub fn init(allocator: std.mem.Allocator, config: Config, log: *LogType, state_machine: StateMachine(SM), storage: StorageType, rng_seed: u64) !Self {
            // Validate configuration before using it.
            try config.validate();

            // Build initial cluster config from config.peers + self
            const initial_peers = try allocator.alloc(ServerId, config.peers.len + 1);
            initial_peers[0] = config.id;
            @memcpy(initial_peers[1..], config.peers);
            const active_config = ClusterConfig{ .servers = initial_peers };

            const peer_ids = try allocator.dupe(ServerId, config.peers);
            const next_index = try allocator.alloc(LogIndex, config.peers.len);
            const match_index = try allocator.alloc(LogIndex, config.peers.len);
            const snapshot_offset = try allocator.alloc(u64, config.peers.len);

            var self = Self{
                .allocator = allocator,
                .config = config,
                .log = log,
                .state_machine = state_machine,
                .storage = storage,
                .active_config = active_config,
                .peer_ids = peer_ids,
                .next_index = next_index,
                .match_index = match_index,
                .snapshot_offset = snapshot_offset,
                .rng = std.Random.DefaultPrng.init(rng_seed),
            };
            self.current_term = self.storage.loadTerm();
            self.voted_for = self.storage.loadVotedFor();
            self.snapshot_index = self.storage.loadLastSnapshotIndex();
            self.snapshot_term = self.storage.loadLastSnapshotTerm();

            // If a snapshot was persisted, restore the state machine from it.
            // Subsequent committed entries after the snapshot are replayed via applyCommittedEntries.
            if (self.snapshot_index > 0) {
                const snap = self.storage.loadSnapshot(allocator) orelse return error.MissingSnapshotData;
                var snap_mut = snap;
                defer snap_mut.deinit(allocator);
                try self.state_machine.restore(snap_mut.data);
                self.last_applied = self.snapshot_index;
                self.commit_index = self.snapshot_index;
            }

            // Replay any persisted configuration entries so the node recovers
            // the latest membership after a restart (§6).
            try self.rebuildConfigFromLog();

            // Cache the serialized active config.
            if (self.cached_config.len > 0) self.allocator.free(self.cached_config);
            self.cached_config = try self.active_config.serialize(allocator);
            self.randomiseElectionTimeout();
            return self;
        }

        pub fn deinit(self: *Self) void {
            self.allocator.free(self.next_index);
            self.allocator.free(self.match_index);
            self.allocator.free(self.snapshot_offset);
            self.allocator.free(self.peer_ids);
            if (self.snapshot_recv_buf.len > 0) self.allocator.free(self.snapshot_recv_buf);
            if (self.cached_config.len > 0) self.allocator.free(self.cached_config);
            self.active_config.deinit(self.allocator);
            if (self.joint_config) |*jc| jc.deinit(self.allocator);
            self.votes_received.deinit(self.allocator);
            self.pre_votes_received.deinit(self.allocator);
        }

        // ===================================================================
        // Tick
        // ===================================================================

        pub fn tick(self: *Self, now_ns: u64) !void {
            switch (self.role) {
                .follower => try self.tickFollower(now_ns),
                .pre_candidate => try self.tickPreCandidate(now_ns),
                .candidate => try self.tickCandidate(now_ns),
                .leader => try self.tickLeader(now_ns),
            }
        }

        fn tickFollower(self: *Self, now_ns: u64) !void {
            if (now_ns < self.election_start_ns + self.election_timeout_ns) return;
            try self.startPreVote(now_ns);
        }

        fn tickPreCandidate(self: *Self, now_ns: u64) !void {
            if (now_ns < self.election_start_ns + self.election_timeout_ns) return;
            try self.startPreVote(now_ns);
        }

        fn tickCandidate(self: *Self, now_ns: u64) !void {
            if (now_ns < self.election_start_ns + self.election_timeout_ns) return;
            try self.startRealElection(now_ns);
        }

        fn tickLeader(self: *Self, now_ns: u64) !void {
            if (now_ns < self.last_heartbeat_ns + self.config.heartbeat_interval_ns) return;
            self.last_heartbeat_ns = now_ns;

            // A freshly-elected leader has no prior quorum timestamp; start the
            // clock from the first tick so a partition from the start still times out.
            if (self.last_quorum_ns == 0) self.last_quorum_ns = now_ns;

            // Check if we have quorum: enough unique peers have responded
            // since the last tick. Reset the mask each round.
            const responded = @popCount(self.quorum_peer_mask) + 1; // +1 for self
            if (responded >= self.active_config.quorum()) {
                self.last_quorum_ns = now_ns;
            }
            self.quorum_peer_mask = 0;

            // §5.2: If the leader hasn't heard from a quorum within the election
            // timeout, step down to allow a new election. Prevents split-brain
            // during asymmetric network partitions.
            if (self.peer_ids.len > 0) {
                if (now_ns - self.last_quorum_ns > self.config.election_timeout_max_ns) {
                    try self.stepDown(self.current_term + 1);
                    return;
                }
            }

            try self.broadcastAppendEntries(now_ns);
        }

        // ===================================================================
        // Election (§5.2) with Pre-Vote (§9.6)
        // ===================================================================

        /// Start a pre-vote (§9.6). The node transitions to pre_candidate and
        /// asks peers whether they would grant a vote, WITHOUT incrementing or
        /// persisting its term. Only if a quorum agrees does it call startRealElection.
        fn startPreVote(self: *Self, now_ns: u64) !void {
            self.role = .pre_candidate;
            self.pre_votes_received.clearRetainingCapacity();
            try self.pre_votes_received.put(self.allocator, self.config.id, {});
            self.election_start_ns = now_ns;
            self.randomiseElectionTimeout();

            if (self.preVoteHaveQuorum()) {
                try self.startRealElection(now_ns);
                return;
            }

            const proposed_term = self.current_term + 1;
            const last_index = self.log.lastIndex();
            const last_term = self.log.termAt(last_index);
            if (self.send_pre_vote) |send| {
                // During joint consensus, send to all servers in the union of configs.
                const all_servers = try self.allServerIds(self.allocator);
                defer self.allocator.free(all_servers);
                for (all_servers) |srv| {
                    if (srv == self.config.id) continue;
                    send(srv, .{
                        .term = proposed_term, .candidate_id = self.config.id,
                        .last_log_index = last_index, .last_log_term = last_term,
                    });
                }
            }
        }

        /// Real election — term is incremented and persisted (§5.2).
        fn startRealElection(self: *Self, now_ns: u64) !void {
            self.current_term += 1;
            try self.storage.storeTerm(self.current_term);
            self.role = .candidate;
            self.voted_for = self.config.id;
            try self.storage.storeVotedFor(self.voted_for);
            self.votes_received.clearRetainingCapacity();
            try self.votes_received.put(self.allocator, self.config.id, {});
            self.election_start_ns = now_ns;
            self.randomiseElectionTimeout();

            if (self.haveQuorum()) { try self.becomeLeader(); return; }

            const last_index = self.log.lastIndex();
            const last_term = self.log.termAt(last_index);
            // §6: during joint consensus, the candidate must request votes from the
            // union of C_old and C_new, and a quorum of each is required to win.
            if (self.send_request_vote) |send| {
                const all_servers = try self.allServerIds(self.allocator);
                defer self.allocator.free(all_servers);
                for (all_servers) |srv| {
                    if (srv == self.config.id) continue;
                    send(srv, .{
                        .term = self.current_term, .candidate_id = self.config.id,
                        .last_log_index = last_index, .last_log_term = last_term,
                    });
                }
            }
        }

        /// Start an election directly (no pre-vote). Used only when we receive
        /// an AppendEntries from a stale leader or see a higher term — in those
        /// cases the cluster is already disrupted so pre-vote is unnecessary.
        /// Also called from tickCandidate when election timeout fires.
        fn startElection(self: *Self, now_ns: u64) !void {
            try self.startRealElection(now_ns);
        }

        // ===================================================================
        // RPC Handlers
        // ===================================================================

        pub fn handleRequestVote(self: *Self, req: rpc.RequestVoteRequest) !rpc.RequestVoteResponse {
            if (req.term < self.current_term) return .{ .term = self.current_term, .vote_granted = false };
            if (req.term > self.current_term) try self.stepDown(req.term);

            // §6: A server grants a vote if the candidate is in its active config
            // or, during joint consensus, in the incoming config.
            const in_joint = if (self.joint_config) |jc| jc.contains(req.candidate_id) else false;
            if (!self.active_config.contains(req.candidate_id) and !in_joint) {
                return .{ .term = self.current_term, .vote_granted = false };
            }

            const granted = blk: {
                if (self.voted_for != null and self.voted_for != req.candidate_id) break :blk false;
                if (req.last_log_term < self.snapshot_term) break :blk false;
                if (req.last_log_term == self.snapshot_term and req.last_log_index < self.snapshot_index) break :blk false;
                const my_last_idx = self.log.lastIndex();
                const my_last_term = self.log.termAt(my_last_idx);
                if (req.last_log_term < my_last_term) break :blk false;
                if (req.last_log_term == my_last_term and req.last_log_index < my_last_idx) break :blk false;
                self.voted_for = req.candidate_id;
                try self.storage.storeVotedFor(self.voted_for);
                break :blk true;
            };
            return .{ .term = self.current_term, .vote_granted = granted };
        }

        /// Handle a PreVoteRequest (§9.6).
        /// Same log-up-to-date logic as handleRequestVote, but does NOT persist
        /// votedFor, step down, or modify any durable state.
        pub fn handlePreVote(self: *const Self, req: rpc.PreVoteRequest) rpc.PreVoteResponse {
            // If the proposed term is stale, deny.
            if (req.term <= self.current_term) return .{ .term = self.current_term, .vote_granted = false };

            // §6: Grant pre-votes to candidates in our active config or, during
            // joint consensus, in the incoming config.
            const in_joint = if (self.joint_config) |jc| jc.contains(req.candidate_id) else false;
            if (!self.active_config.contains(req.candidate_id) and !in_joint) {
                return .{ .term = self.current_term, .vote_granted = false };
            }

            const granted = blk: {
                if (req.last_log_term < self.snapshot_term) break :blk false;
                if (req.last_log_term == self.snapshot_term and req.last_log_index < self.snapshot_index) break :blk false;
                const my_last_idx = self.log.lastIndex();
                const my_last_term = self.log.termAt(my_last_idx);
                if (req.last_log_term < my_last_term) break :blk false;
                if (req.last_log_term == my_last_term and req.last_log_index < my_last_idx) break :blk false;
                break :blk true;
            };
            return .{ .term = self.current_term, .vote_granted = granted };
        }

        pub fn handleAppendEntries(self: *Self, req: rpc.AppendEntriesRequest, now_ns: u64) !rpc.AppendEntriesResponse {
            if (req.term < self.current_term) return .{ .term = self.current_term, .success = false };

            if (req.term > self.current_term) {
                // Always adopt the higher term and revert to follower (Figure 2).
                try self.stepDown(req.term);
                self.election_start_ns = now_ns;
            } else if (req.term == self.current_term) {
                // Same term: step down if we thought we were a leader/candidate.
                if (self.role == .candidate or self.role == .pre_candidate) {
                    self.role = .follower;
                    self.votes_received.clearRetainingCapacity();
                    self.pre_votes_received.clearRetainingCapacity();
                } else if (self.role == .leader) {
                    self.role = .follower;
                }
                self.election_start_ns = now_ns;
            }

            // Record the leader's identity.
            self.current_leader = req.leader_id;

            // §6: Follower learns the leader's config from AppendEntries.
            // If the leader has a config at a higher index than ours, update our config.
            if (req.leader_config_index > self.active_config_index and req.leader_config.len > 0) {
                const leader_config = try ClusterConfig.deserialize(req.leader_config, self.allocator);
                self.active_config.deinit(self.allocator);
                self.active_config = leader_config;
                self.active_config_index = req.leader_config_index;
                // Drop any stale joint config
                if (self.joint_config) |*jc| {
                    jc.deinit(self.allocator);
                    self.joint_config = null;
                }
            }

            if (req.prev_log_index > 0) {
                if (req.prev_log_index > self.log.lastIndex()) {
                    return .{ .term = self.current_term, .success = false, .conflict_index = self.log.lastIndex(), .conflict_term = 0 };
                }
                if (self.log.termAt(req.prev_log_index) != req.prev_log_term) {
                    const conflict_term = self.log.termAt(req.prev_log_index);
                    var conflict_idx = req.prev_log_index;
                    while (conflict_idx > 0 and self.log.termAt(conflict_idx) == conflict_term) conflict_idx -= 1;
                    return .{ .term = self.current_term, .success = false, .conflict_index = conflict_idx + 1, .conflict_term = conflict_term };
                }
            }

            const base = self.log.baseIndex();
            for (req.entries) |wire_entry| {
                if (wire_entry.index <= base) continue; // already compacted

                if (wire_entry.index <= self.log.lastIndex()) {
                    if (self.log.termAt(wire_entry.index) == wire_entry.term) continue; // already matches
                    try self.log.truncate(wire_entry.index - 1);
                } else if (wire_entry.index != self.log.lastIndex() + 1) {
                    // Protocol gap: entries must be contiguous after prev_log_index.
                    // Skip safely; a correct leader will retry.
                    continue;
                }
                _ = try self.log.appendEntry(wire_entry.term, wire_entry.entry_type, wire_entry.data);
            }

            if (req.leader_commit > self.commit_index) {
                const last_new = if (req.entries.len > 0) req.entries[req.entries.len - 1].index else req.prev_log_index;
                self.commit_index = @min(req.leader_commit, last_new);
            }
            try self.applyCommittedEntries();
            return .{ .term = self.current_term, .success = true, .last_confirmed_index = self.log.lastIndex() };
        }

        pub fn handleInstallSnapshot(self: *Self, req: rpc.InstallSnapshotRequest, now_ns: u64) !rpc.InstallSnapshotResponse {
            if (req.term < self.current_term) return .{ .term = self.current_term, .success = false };
            if (req.term > self.current_term) try self.stepDown(req.term);

            // Reset the election timer: a valid leader is contacting us.
            self.election_start_ns = now_ns;

            // Snapshot is stale or already covered by committed entries: acknowledge but skip.
            if (req.last_included_index <= self.snapshot_index or req.last_included_index <= self.commit_index) {
                return .{ .term = self.current_term, .success = true };
            }

            // Chunked snapshot receive: accumulate chunks based on offset.
            if (req.offset == 0) {
                // Start a new snapshot receive — free any previous partial buffer.
                if (self.snapshot_recv_buf.len > 0) self.allocator.free(self.snapshot_recv_buf);
                self.snapshot_recv_buf = try self.allocator.alloc(u8, req.data.len);
                @memcpy(self.snapshot_recv_buf, req.data);
                self.snapshot_recv_offset = req.data.len;
                self.snapshot_recv_leader = req.leader_id;
                self.snapshot_recv_last_index = req.last_included_index;
                self.snapshot_recv_last_term = req.last_included_term;
            } else if (req.offset == self.snapshot_recv_offset and
                req.leader_id == self.snapshot_recv_leader and
                req.last_included_index == self.snapshot_recv_last_index and
                req.last_included_term == self.snapshot_recv_last_term)
            {
                // Continuation chunk: append to buffer.
                const new_len = self.snapshot_recv_offset + req.data.len;
                self.snapshot_recv_buf = try self.allocator.realloc(self.snapshot_recv_buf, new_len);
                @memcpy(self.snapshot_recv_buf[self.snapshot_recv_offset..], req.data);
                self.snapshot_recv_offset = new_len;
            }
            // If offset doesn't match or the snapshot identity changed, this is a duplicate,
            // out-of-order chunk, or a new snapshot from a different leader — ignore it.
            // The next offset-0 chunk will start fresh.

            if (req.done and self.snapshot_recv_offset > 0) {
                const data = self.snapshot_recv_buf;
                defer self.allocator.free(data);
                self.snapshot_recv_buf = &.{};
                self.snapshot_recv_offset = 0;

                try self.storage.storeSnapshot(self.snapshot_recv_last_index, self.snapshot_recv_last_term, data);
                try self.state_machine.restore(data);
                try self.log.replaceWithSnapshot(self.snapshot_recv_last_index, self.snapshot_recv_last_term);
                self.snapshot_index = self.snapshot_recv_last_index;
                self.snapshot_term = self.snapshot_recv_last_term;
                self.last_applied = self.snapshot_recv_last_index;
                self.commit_index = @max(self.commit_index, self.snapshot_recv_last_index);
                self.snapshot_recv_leader = 0;
            }
            return .{ .term = self.current_term, .success = true };
        }

        // ===================================================================
        // Snapshot (§7)
        // ===================================================================

        pub fn takeSnapshot(self: *Self) !void {
            if (self.last_applied <= self.snapshot_index) return;
            // Only snapshot after all committed entries have been applied, so we never
            // discard committed-but-unapplied entries.
            if (self.last_applied < self.commit_index) return error.UncommittedEntriesNotApplied;

            const snap_index = self.last_applied;
            const snap_term = self.log.termAt(snap_index);
            const data = try self.state_machine.snapshot(self.allocator);
            defer self.allocator.free(data);

            try self.storage.storeSnapshot(snap_index, snap_term, data);
            try self.log.replaceWithSnapshot(snap_index, snap_term);
            self.snapshot_index = snap_index;
            self.snapshot_term = snap_term;
        }

        // ===================================================================
        // Client requests
        // ===================================================================
        // ---

        pub fn clientAppend(self: *Self, data: []const u8) !LogIndex {
            if (self.role != .leader) return error.NotLeader;
            const idx = try self.log.append(self.current_term, data);
            // Try to commit immediately (needed for single-node clusters) and
            // start replicating the new entry (pipelining).
            try self.advanceCommitIndex();
            try self.broadcastAppendEntries(0);
            return idx;
        }

        /// Append multiple data items as individual log entries and immediately
        /// start replication. More efficient than calling `clientAppend` in a
        /// loop because entries are appended without intermediate broadcasts.
        pub fn clientAppendBatch(self: *Self, data_items: []const []const u8) ![]LogIndex {
            if (self.role != .leader) return error.NotLeader;
            const allocator = self.allocator;
            const indices = try allocator.alloc(LogIndex, data_items.len);
            errdefer allocator.free(indices);
            for (data_items, 0..) |data, i| {
                indices[i] = try self.log.append(self.current_term, data);
            }
            // Try to commit immediately and start replication.
            try self.advanceCommitIndex();
            try self.broadcastAppendEntries(0);
            return indices;
        }

        // ---- Cluster membership change (§6) ----

        /// Initiate a cluster membership change as leader.
        /// Phase 1: append a C_old,new (joint consensus) entry.
        /// Once committed, phase 2 automatically appends a C_new entry.
        /// `new_servers` is the desired final set of voting members.
        pub fn clusterChangeRequest(self: *Self, new_servers: []const ServerId) !void {
            if (self.role != .leader) return error.NotLeader;
            if (self.joint_config != null) return error.AlreadyInJointConsensus;

            // Serialize the new config
            const new_config = ClusterConfig{ .servers = new_servers };
            const config_bytes = try new_config.serialize(self.allocator);
            defer self.allocator.free(config_bytes);

            // Prepend phase byte (0 = joint, 1 = final) — needed by handleConfigEntry.
            var buf = std.ArrayListUnmanaged(u8).empty;
            defer buf.deinit(self.allocator);
            try buf.append(self.allocator, 0); // phase byte: joint entry
            try buf.appendSlice(self.allocator, config_bytes);

            // Append the C_old,new (joint) config entry
            _ = try self.log.appendEntry(self.current_term, .configuration, buf.items);
        }

        // ===================================================================
        // Linearizable reads (§8) — ReadIndex
        // ===================================================================

        /// Perform a linearizable read using the ReadIndex protocol (§8).
        /// Records the current commit index and immediately sends a heartbeat
        /// to confirm leadership. Returns the commit index at the time of the
        /// call; the caller must wait until `lastApplied() >= returned_index`
        /// before reading from the state machine.
        ///
        /// Returns `error.NotLeader` if the node is not the leader, or
        /// `error.NoCommittedEntryInTerm` if no entry from the current term
        /// has been committed yet (wait for the no-op to replicate).
        pub fn readIndex(self: *Self) !LogIndex {
            if (self.role != .leader) return error.NotLeader;

            // §8, §3.5 (raft thesis): The leader must have at least one
            // committed entry from its current term to safely serve reads.
            // The no-op entry on becomeLeader guarantees this once committed.
            const last_committed_term = self.log.termAt(self.commit_index);
            if (last_committed_term < self.current_term) return error.NoCommittedEntryInTerm;

            // Record the commit index and start a new confirmation round.
            self.pending_read_commit = self.commit_index;
            self.pending_read_round += 1;
            self.read_response_mask = 0;
            // We need (quorum - 1) peer responses excluding ourself.
            self.responses_needed_for_read = self.active_config.quorum() - 1;

            // Broadcast a heartbeat to confirm leadership with the cluster.
            try self.broadcastAppendEntries(0);

            // If no peer responses are needed (single-node cluster), confirm immediately.
            if (self.responses_needed_for_read == 0) {
                self.confirmed_read_round = self.pending_read_round;
            }

            return self.pending_read_commit;
        }

        /// Returns true when the read at `commit_index` is safe to serve.
        /// Safe means: a quorum of peers have responded to the heartbeat
        /// confirming the leader's term, AND the state machine has been
        /// applied at least up to `commit_index`.
        pub fn isReadSafe(self: *const Self, commit: LogIndex) bool {
            // Must have confirmed quorum for this or a later round
            if (self.confirmed_read_round < self.pending_read_round) return false;
            // Must have applied at least up to the recorded commit index
            if (self.last_applied < commit) return false;
            return true;
        }

        /// The highest log index that has been applied to the state machine.
        /// Callers use this to determine when a read is safe after calling `readIndex`.
        pub fn lastApplied(self: *const Self) LogIndex {
            return self.last_applied;
        }

        /// The highest log index known to be committed.
        pub fn commitIndex(self: *const Self) LogIndex {
            return self.commit_index;
        }

        /// Helper: get the union of all servers in the current effective configs.
        /// Caller must free the returned slice.
        fn allServerIds(self: *const Self, allocator: std.mem.Allocator) ![]ServerId {
            const active_servers = self.active_config.servers;
            const joint_servers = if (self.joint_config) |jc| jc.servers else &.{};

            // Count unique servers
            var unique = std.ArrayListUnmanaged(ServerId).empty;
            defer unique.deinit(allocator);
            for (active_servers) |s| try unique.append(allocator, s);
            for (joint_servers) |s| {
                var found = false;
                for (active_servers) |a| if (a == s) { found = true; break; };
                if (!found) try unique.append(allocator, s);
            }
            return unique.toOwnedSlice(allocator);
        }

        /// Get the peer IDs for the current peer set (excluding self).
        fn getPeerIds(self: *const Self) []const ServerId {
            return self.peer_ids;
        }

        /// Rebuild peer tracking arrays when membership changes.
        fn rebuildPeerTracking(self: *Self) !void {
            // Collect all unique peer IDs (union of active + joint, excluding self)
            const all = try self.allServerIds(self.allocator);
            defer self.allocator.free(all);

            var new_peers = std.ArrayListUnmanaged(ServerId).empty;
            defer new_peers.deinit(self.allocator);
            for (all) |s| if (s != self.config.id) try new_peers.append(self.allocator, s);

            const n = new_peers.items.len;

            // Allocate new arrays
            const new_peer_ids = try self.allocator.dupe(ServerId, new_peers.items);
            var new_next = try self.allocator.alloc(LogIndex, n);
            var new_match = try self.allocator.alloc(LogIndex, n);
            var new_snap_off = try self.allocator.alloc(u64, n);

            // Copy over existing next/match/snapshot_offset for servers that persist, init new ones
            const last_idx = self.log.lastIndex() + 1;
            for (new_peer_ids, 0..) |pid, i| {
                const old_idx = for (self.peer_ids, 0..) |op, j| { if (op == pid) break j; } else null;
                if (old_idx) |oi| {
                    new_next[i] = self.next_index[oi];
                    new_match[i] = self.match_index[oi];
                    new_snap_off[i] = self.snapshot_offset[oi];
                } else {
                    new_next[i] = last_idx;
                    new_match[i] = 0;
                    new_snap_off[i] = 0;
                }
            }

            // Replace
            self.allocator.free(self.peer_ids);
            self.allocator.free(self.next_index);
            self.allocator.free(self.match_index);
            self.allocator.free(self.snapshot_offset);
            self.peer_ids = new_peer_ids;
            self.next_index = new_next;
            self.match_index = new_match;
            self.snapshot_offset = new_snap_off;
        }

        /// Replay configuration entries from the persisted log on restart so
        /// that the node recovers the latest cluster membership (§6).
        fn rebuildConfigFromLog(self: *Self) !void {
            const base = self.log.baseIndex();
            const last = self.log.lastIndex();
            var i: LogIndex = base + 1;
            while (i <= last) : (i += 1) {
                const entry = self.log.get(i) orelse break;
                if (entry.entry_type == .configuration) {
                    try self.handleConfigEntry(entry.index, entry.data);
                }
            }
        }

        // ===================================================================
        // Internal helpers
        // ===================================================================

        fn stepDown(self: *Self, new_term: Term) !void {
            self.current_term = new_term;
            try self.storage.storeTerm(self.current_term);
            self.role = .follower;
            self.voted_for = null;
            try self.storage.storeVotedFor(self.voted_for);
            self.votes_received.clearRetainingCapacity();
            self.pre_votes_received.clearRetainingCapacity();
            self.election_start_ns = 0;
            // Reset read tracking — leadership is lost. Increment past
            // confirmed_read_round so isReadSafe returns false until a new
            // readIndex round is confirmed.
            self.pending_read_round += 1;
            self.confirmed_read_round = 0;
            self.read_response_mask = 0;
            self.responses_needed_for_read = 0;
            self.current_leader = null;
            self.last_quorum_ns = 0;
            self.quorum_peer_mask = 0;
        }

        fn randomiseElectionTimeout(self: *Self) void {
            const range = self.config.election_timeout_max_ns - self.config.election_timeout_min_ns;
            self.election_timeout_ns = self.config.election_timeout_min_ns + self.rng.random().uintAtMost(u64, range);
        }

        fn broadcastAppendEntries(self: *Self, _now_ns: u64) !void {
            _ = _now_ns;
            const last_idx = self.log.lastIndex();
            const send_ae = self.send_append_entries;
            const send_snap = self.send_install_snapshot;

            // Use cached serialized config to avoid re-allocating on every heartbeat.
            const config_data = self.cached_config;

            for (self.peer_ids, 0..) |peer, i| {
                const next = if (i < self.next_index.len) self.next_index[i] else 1;

                // §7: If follower needs a snapshot, send chunks
                if (next <= self.snapshot_index and next > 0) {
                    if (send_snap) |s| {
                        const snap = self.storage.loadSnapshot(self.allocator);
                        if (snap) |snapshot| {
                            var snap_mut = snapshot;
                            defer snap_mut.deinit(self.allocator);
                            const snap_len = snap_mut.data.len;
                            const offset = self.snapshot_offset[i];
                            const chunk_size = @min(@as(u64, 256 * 1024), snap_len - offset);
                            const done = offset + chunk_size >= snap_len;
                            s(peer, .{
                                .term = self.current_term,
                                .leader_id = self.config.id,
                                .last_included_index = snap_mut.last_included_index,
                                .last_included_term = snap_mut.last_included_term,
                                .offset = offset,
                                .data = snap_mut.data[offset..][0..chunk_size],
                                .done = done,
                            });
                            if (done) {
                                self.next_index[i] = snap_mut.last_included_index + 1;
                                self.snapshot_offset[i] = 0;
                            } else {
                                self.snapshot_offset[i] = offset + chunk_size;
                            }
                        }
                    }
                    continue;
                }

                if (next > last_idx) {
                    if (send_ae) |s| s(peer, .{
                        .term = self.current_term, .leader_id = self.config.id,
                        .prev_log_index = last_idx, .prev_log_term = self.log.termAt(last_idx),
                        .entries = &.{}, .leader_commit = self.commit_index,
                        .leader_config = config_data, .leader_config_index = self.active_config_index,
                    });
                } else {
                    const prev_idx = if (next > 0) next - 1 else @as(LogIndex, 0);
                    const entries_slice = self.log.sliceFrom(next);
                    var wire_entries: std.ArrayListUnmanaged(rpc.LogEntryWire) = .empty;
                    defer wire_entries.deinit(self.allocator);
                    try wire_entries.ensureTotalCapacity(self.allocator, entries_slice.len);
                    for (entries_slice) |e| wire_entries.appendAssumeCapacity(.{
                        .term = e.term, .index = e.index,
                        .entry_type = e.entry_type, .data = e.data,
                    });
                    if (send_ae) |s| s(peer, .{
                        .term = self.current_term, .leader_id = self.config.id,
                        .prev_log_index = prev_idx, .prev_log_term = self.log.termAt(prev_idx),
                        .entries = wire_entries.items, .leader_commit = self.commit_index,
                        .leader_config = config_data, .leader_config_index = self.active_config_index,
                    });
                }
            }
        }

        pub fn applyCommittedEntries(self: *Self) !void {
            while (self.last_applied < self.commit_index) {
                const next = self.last_applied + 1;
                const entry = self.log.get(next) orelse break;
                self.last_applied = next;

                if (entry.entry_type == .configuration) {
                    // §6: Handle configuration entry
                    try self.handleConfigEntry(entry.index, entry.data);
                } else {
                    self.state_machine.apply(self.last_applied, entry.data);
                }
            }
        }

        /// Step down as leader without changing term (used when a committed
        /// configuration entry removes us from the cluster).
        fn relinquishLeadership(self: *Self) void {
            self.role = .follower;
            self.current_leader = null;
            self.votes_received.clearRetainingCapacity();
            self.pre_votes_received.clearRetainingCapacity();
            self.last_quorum_ns = 0;
            self.quorum_peer_mask = 0;
            self.pending_read_round += 1;
            self.confirmed_read_round = 0;
            self.read_response_mask = 0;
            self.responses_needed_for_read = 0;
        }

        /// Process a committed configuration entry (§6).
        fn handleConfigEntry(self: *Self, index: LogIndex, data: []const u8) !void {
            if (data.len < 1) return;

            const phase = data[0]; // phase byte: 0 = joint, 1 = final
            const config_data = data[1..]; // remaining bytes are the serialized config

            if (phase == 1 and self.joint_config != null) {
                // We are in joint consensus — this config entry is the final C_new.
                const parsed = try ClusterConfig.deserialize(config_data, self.allocator);
                self.active_config.deinit(self.allocator);
                if (self.joint_config) |*jc| jc.deinit(self.allocator);
                self.active_config = parsed;
                self.joint_config = null;
                self.joint_config_index = 0;
                self.active_config_index = index;
                // Re-cache the serialized config for heartbeat broadcasts.
                if (self.cached_config.len > 0) self.allocator.free(self.cached_config);
                self.cached_config = self.active_config.serialize(self.allocator) catch blk: {
                    self.cached_config = &.{};
                    break :blk &.{};
                };

                // Rebuild peer tracking for the new config
                try self.rebuildPeerTracking();

                // If the new configuration removes us, step down immediately.
                if (self.role == .leader and !self.active_config.contains(self.config.id)) {
                    self.relinquishLeadership();
                }
            } else if (data[0] == 0) {
                // Not in joint — this is a C_old,new (joint) entry.
                if (self.joint_config) |*jc| jc.deinit(self.allocator);
                const parsed = try ClusterConfig.deserialize(config_data, self.allocator);

                self.joint_config = parsed;
                self.joint_config_index = index;

                // Rebuild peer tracking to include servers from both configs
                try self.rebuildPeerTracking();
            }
        }

        // ===================================================================
        // Leader response handling
        // ===================================================================

        pub fn handleAppendEntriesResponse(self: *Self, peer: ServerId, resp: rpc.AppendEntriesResponse) !void {
            if (self.role != .leader) return;
            if (resp.term > self.current_term) { try self.stepDown(resp.term); return; }
            const peer_idx = for (self.peer_ids, 0..) |p, i| { if (p == peer) break i; } else return;
            // Membership-shrink guard: after a removal commits, `rebuildPeerTracking`
            // shrinks peer_ids/next_index/match_index in lockstep, but an ack queued
            // BEFORE the shrink can arrive with a peer id that now maps to a stale
            // index. The prior `peer_idx >= next_index.len` check was insufficient
            // because all three arrays resize together; a stale id could resolve to
            // a valid-looking index into a different (removed) peer and panic on
            // `next_index[peer_idx]`. Bounds-check against every parallel array, and
            // drop responses from a peer no longer in the active/joint config.
            if (peer_idx >= self.next_index.len or peer_idx >= self.match_index.len) return;
            const in_active = self.active_config.contains(peer);
            const in_joint = if (self.joint_config) |jc| jc.contains(peer) else false;
            if (!in_active and !in_joint) return;

            if (resp.success) {
                if (resp.last_confirmed_index > self.match_index[peer_idx]) {
                    self.match_index[peer_idx] = resp.last_confirmed_index;
                    self.next_index[peer_idx] = self.match_index[peer_idx] + 1;
                }
                try self.advanceCommitIndex();
                // `advanceCommitIndex` can commit a final config entry, which in turn
                // calls `handleConfigEntry` → `rebuildPeerTracking` and shrinks the
                // peer arrays. Re-resolve `peer_idx` against the possibly-shrunk arrays
                // and drop this ack if the peer was just removed (membership-shrink
                // re-entrancy — the stale index would otherwise panic below).
                const new_idx = for (self.peer_ids, 0..) |p, i| { if (p == peer) break i; } else return;
                if (new_idx >= self.next_index.len or new_idx >= self.match_index.len) return;
                // Pipelining: immediately send any remaining pending entries
                // to this follower instead of waiting for the next heartbeat.
                if (self.next_index[new_idx] <= self.log.lastIndex()) {
                    try self.broadcastAppendEntries(0);
                }
                // Track heartbeat responses for ReadIndex quorum confirmation (§8).
                // Use a bitmask so duplicate responses from the same peer cannot
                // spuriously confirm a read round.
                if (self.responses_needed_for_read > 0 and self.active_config.contains(peer)) {
                    const bit = @as(u64, 1) << @as(u6, @intCast(peer_idx));
                    self.read_response_mask |= bit;
                    if (@popCount(self.read_response_mask) >= self.responses_needed_for_read) {
                        self.confirmed_read_round = self.pending_read_round;
                    }
                }
                // Track quorum liveness: mark this peer as having responded.
                // tickLeader checks accumulated bits to confirm quorum.
                if (self.active_config.contains(peer)) {
                    const bit = @as(u64, 1) << @as(u6, @intCast(peer_idx));
                    self.quorum_peer_mask |= bit;
                }
            } else if (self.next_index[peer_idx] > 1) {
                if (resp.conflict_term > 0) {
                    var new_next = self.next_index[peer_idx] - 1;
                    while (new_next > 0 and self.log.termAt(new_next) >= resp.conflict_term) new_next -= 1;
                    self.next_index[peer_idx] = new_next + 1;
                } else {
                    self.next_index[peer_idx] -= 1;
                }
            }
        }

        pub fn handleRequestVoteResponse(self: *Self, peer: ServerId, resp: rpc.RequestVoteResponse) !void {
            if (self.role != .candidate) return;
            if (resp.term > self.current_term) { try self.stepDown(resp.term); return; }
            if (resp.term < self.current_term) return; // stale response
            if (resp.vote_granted) {
                const in_active = self.active_config.contains(peer);
                const in_joint = if (self.joint_config) |jc| jc.contains(peer) else false;
                if (in_active or in_joint) {
                    try self.votes_received.put(self.allocator, peer, {});
                    if (self.haveQuorum()) try self.becomeLeader();
                }
            }
        }

        /// Handle a PreVoteResponse (§9.6).
        /// Only a pre_candidate processes these. If we get enough grants,
        /// start the real election.
        pub fn handlePreVoteResponse(self: *Self, peer: ServerId, resp: rpc.PreVoteResponse) !void {
            if (self.role != .pre_candidate) return;
            // If the peer reports a higher term than ours, step down.
            if (resp.term > self.current_term) { try self.stepDown(resp.term); return; }
            if (resp.term < self.current_term) return; // stale response
            if (resp.vote_granted) {
                const in_active = self.active_config.contains(peer);
                const in_joint = if (self.joint_config) |jc| jc.contains(peer) else false;
                if (in_active or in_joint) {
                    try self.pre_votes_received.put(self.allocator, peer, {});
                    if (self.preVoteHaveQuorum()) try self.startRealElection(self.election_start_ns);
                }
            }
        }

        pub fn becomeLeader(self: *Self) !void {
            self.role = .leader;
            // Keep voted_for == self.config.id: we voted for ourselves this term.
            self.current_leader = self.config.id;
            self.last_quorum_ns = 0;
            self.quorum_peer_mask = 0;
            self.votes_received.clearRetainingCapacity();
            self.pre_votes_received.clearRetainingCapacity();
            self.read_response_mask = 0;
            self.responses_needed_for_read = 0;
            const last_idx = self.log.lastIndex() + 1;
            for (self.next_index, 0..) |*ni, i| { ni.* = last_idx; self.match_index[i] = 0; }

            // §8: Append a no-op entry to establish commitment authority for this term.
            _ = try self.log.append(self.current_term, &.{});

            // §6: If we were elected while a joint consensus entry was already
            // committed, append the final C_new entry now so the transition completes.
            if (self.joint_config != null and self.commit_index >= self.joint_config_index) {
                const data = self.joint_config.?.serialize(self.allocator) catch return;
                defer self.allocator.free(data);
                var buf = std.ArrayListUnmanaged(u8).empty;
                buf.append(self.allocator, 1) catch return;
                buf.appendSlice(self.allocator, data) catch return;
                defer buf.deinit(self.allocator);
                _ = self.log.appendEntry(self.current_term, .configuration, buf.items) catch return;
            }

            // Try to commit the no-op immediately. In a single-node cluster it
            // commits right away; in a multi-node cluster it waits for replication.
            try self.advanceCommitIndex();
            try self.broadcastAppendEntries(0);
        }

        fn countVotes(votes: *const std.AutoHashMapUnmanaged(ServerId, void), config: ClusterConfig) usize {
            var n: usize = 0;
            var it = votes.keyIterator();
            while (it.next()) |id| {
                if (config.contains(id.*)) n += 1;
            }
            return n;
        }

        fn haveQuorum(self: *const Self) bool {
            const active_ok = countVotes(&self.votes_received, self.active_config) >= self.active_config.quorum();
            if (!active_ok) return false;
            if (self.joint_config) |jc| {
                return countVotes(&self.votes_received, jc) >= jc.quorum();
            }
            return true;
        }

        fn preVoteHaveQuorum(self: *const Self) bool {
            const active_ok = countVotes(&self.pre_votes_received, self.active_config) >= self.active_config.quorum();
            if (!active_ok) return false;
            if (self.joint_config) |jc| {
                return countVotes(&self.pre_votes_received, jc) >= jc.quorum();
            }
            return true;
        }

        fn advanceCommitIndex(self: *Self) !void {
            var n = self.log.lastIndex();
            while (n > self.commit_index) {
                if (self.log.termAt(n) != self.current_term) { if (n == 0) break; n -= 1; continue; }

                // Count replication per config. A server only counts toward a
                // config's quorum if it is actually a member of that config.
                var active_count: usize = if (self.active_config.contains(self.config.id)) 1 else 0;
                var joint_count: usize = if (self.joint_config) |jc| (if (jc.contains(self.config.id)) 1 else 0) else 0;

                for (self.match_index, 0..) |mi, i| {
                    if (mi >= n) {
                        const pid = self.peer_ids[i];
                        if (self.active_config.contains(pid)) active_count += 1;
                        if (self.joint_config) |jc| {
                            if (jc.contains(pid)) joint_count += 1;
                        }
                    }
                }

                const active_quorum = self.active_config.quorum();
                const satisfied = if (self.joint_config) |jc|
                    active_count >= active_quorum and joint_count >= jc.quorum()
                else
                    active_count >= active_quorum;

                if (satisfied) {
                    self.commit_index = n;
                    try self.applyCommittedEntries();

                    // Check if we just committed a config entry as leader.
                    // If it was a C_old,new entry (joint), append the final C_new.
                    if (self.role == .leader and self.joint_config != null) {
                        // Check if the committed entry is a config entry
                        const committed = self.log.get(n);
                        if (committed) |ce| {
                            if (ce.entry_type == .configuration) {
                                // This was a joint config entry — append the final C_new.
                                // Serialize joint_config as a "final" entry (phase=1).
                                const data = self.joint_config.?.serialize(self.allocator) catch return;
                                defer self.allocator.free(data);
                                // Prepend phase byte
                                var buf = std.ArrayListUnmanaged(u8).empty;
                                buf.append(self.allocator, 1) catch return;
                                buf.appendSlice(self.allocator, data) catch return;
                                defer buf.deinit(self.allocator);
                                _ = self.log.appendEntry(self.current_term, .configuration, buf.items) catch {};
                            }
                        }
                    }
                    break;
                }
                if (n == 0) break;
                n -= 1;
            }
        }
    };
}
