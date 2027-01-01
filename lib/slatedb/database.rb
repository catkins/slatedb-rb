# frozen_string_literal: true

module SlateDb
  class Database # rubocop:disable Metrics/ClassLength
    private_class_method :new

    class << self
      # Open a database at the given path.
      #
      # @param path [String] The path identifier for the database
      # @param url [String, nil] Optional object store URL (e.g., "s3://bucket/path")
      # @param merge_operator [Symbol, String, nil] Optional built-in merge operator
      #   (:string_concat or :concat). Ruby callbacks are not supported.
      # @param compactor_checkpoint_lifetime [Integer, nil] How long compaction inputs
      #   are protected from garbage collection, in milliseconds (default: 15 minutes).
      #   Reads using those inputs must finish within this time.
      # @param sorted_run_consolidation_threshold [Integer, nil] Sorted-run count above
      #   which fallback consolidation starts. Zero disables it (default); use at least
      #   two to enable it. One is disabled by SlateDB with a warning. This is not a hard limit.
      # @param experimental_incremental_compaction [Boolean, nil] Publish sorted-run
      #   compaction output before completion (experimental, disabled by default).
      # @param sst_block_alignment [Boolean, nil] Align SST data blocks to 4 KiB
      #   boundaries (disabled by default; incompatible with compression).
      # @param expected_writer_epoch [Integer, nil] Claim current epoch plus one,
      #   only if the stored epoch equals this value.
      # @param writer_epoch [Integer, nil] Claim an externally assigned epoch.
      #   Must exceed the stored epoch. Cannot be combined with expected_writer_epoch.
      # @param cache [HybridCache, nil] Shared block cache. Close it after all users.
      # @param mirror [ObjectStoreMirror, nil] Shared local SST mirror. Replaces url.
      # @yield [db] If a block is given, yields the database and ensures it's closed
      # @return [Database] The opened database (or block result if block given)
      #
      # @example Open a database
      #   db = SlateDb::Database.open("/tmp/mydb")
      #   db.put("key", "value")
      #   db.close
      #
      # @example Open with block (auto-close)
      #   SlateDb::Database.open("/tmp/mydb") do |db|
      #     db.put("key", "value")
      #   end # automatically closed
      #
      # @example Open with S3 backend
      #   db = SlateDb::Database.open("/tmp/mydb", url: "s3://mybucket/path")
      #
      def open(path, url: nil, merge_operator: nil,
               compactor_checkpoint_lifetime: nil, sorted_run_consolidation_threshold: nil,
               experimental_incremental_compaction: nil, sst_block_alignment: nil,
               expected_writer_epoch: nil, writer_epoch: nil, cache: nil, mirror: nil)
        opts = {
          compactor_checkpoint_lifetime: compactor_checkpoint_lifetime,
          sorted_run_consolidation_threshold: sorted_run_consolidation_threshold,
          experimental_incremental_compaction: experimental_incremental_compaction,
          sst_block_alignment: sst_block_alignment,
          expected_writer_epoch: expected_writer_epoch,
          writer_epoch: writer_epoch,
          cache: cache,
          mirror: mirror
        }.compact

        unless merge_operator.nil? || merge_operator.is_a?(Symbol) || merge_operator.is_a?(String)
          raise ArgumentError, "merge_operator must be :string_concat or :concat; Ruby callbacks are not supported"
        end

        opts[:merge_operator] = merge_operator.to_s if merge_operator

        db = _open(path, url, opts)
        return db unless block_given?

        begin
          yield db
        ensure
          begin
            db.close
          rescue StandardError
            nil
          end
        end
      end
    end

    # Get a value by key.
    #
    # @param key [String] The key to look up
    # @param durability_filter [String, nil] Filter by durability level ("remote" or "memory")
    # @param dirty [Boolean, nil] Whether to include uncommitted data
    # @param cache_blocks [Boolean, nil] Whether to cache blocks
    # @param max_concurrent_sources [Integer, nil] Concurrent sources to fetch after
    #   the first source misses (default: 1; zero also means serial fetching).
    # @return [String, nil] The value, or nil if not found
    #
    # @example Basic get
    #   value = db.get("mykey")
    #
    # @example Get with options
    #   value = db.get("mykey", durability_filter: "memory", dirty: true)
    #
    def get(key, durability_filter: nil, dirty: nil, cache_blocks: nil, max_concurrent_sources: nil)
      opts = {}
      opts[:durability_filter] = durability_filter.to_s if durability_filter
      opts[:dirty] = dirty unless dirty.nil?
      opts[:cache_blocks] = cache_blocks unless cache_blocks.nil?
      opts[:max_concurrent_sources] = max_concurrent_sources unless max_concurrent_sources.nil?

      if opts.empty?
        _get(key)
      else
        _get_with_options(key, opts)
      end
    end

    # Get a key-value pair with SlateDB metadata.
    #
    # @param key [String] The key to look up
    # @param durability_filter [String, nil] Filter by durability level ("remote" or "memory")
    # @param dirty [Boolean, nil] Whether to include uncommitted data
    # @param cache_blocks [Boolean, nil] Whether to cache blocks
    # @return [Hash, nil] A hash with :key, :value, :seq, :create_ts, and :expire_ts, or nil if not found
    # @param max_concurrent_sources [Integer, nil] Concurrent sources after the first
    #   miss. See {#get}.
    #
    # @example Inspect metadata
    #   entry = db.get_key_value("mykey")
    #   entry[:value] # => "myvalue"
    #   entry[:seq]   # => sequence number
    #
    def get_key_value(key, durability_filter: nil, dirty: nil, cache_blocks: nil, max_concurrent_sources: nil)
      opts = {}
      opts[:durability_filter] = durability_filter.to_s if durability_filter
      opts[:dirty] = dirty unless dirty.nil?
      opts[:cache_blocks] = cache_blocks unless cache_blocks.nil?
      opts[:max_concurrent_sources] = max_concurrent_sources unless max_concurrent_sources.nil?

      if opts.empty?
        _get_key_value(key)
      else
        _get_key_value_with_options(key, opts)
      end
    end

    alias get_entry get_key_value

    # Store a key-value pair.
    #
    # @param key [String] The key to store
    # @param value [String] The value to store
    # @param ttl [Integer, nil] Time-to-live in milliseconds
    # @param await_durable [Boolean] Whether to wait for durability (default: true)
    # @param seqnum [Integer, nil] User-supplied sequence number for this write.
    #   When provided (and non-zero), it is used instead of the internally
    #   generated sequence number. It must be strictly greater than the current
    #   maximum sequence number or the write fails. (Requires SlateDB >= 0.13.0)
    # @return [void]
    #
    # @example Basic put
    #   db.put("mykey", "myvalue")
    #
    # @example Put with TTL
    #   db.put("mykey", "myvalue", ttl: 60_000) # expires in 60 seconds
    #
    # @example Put without waiting for durability
    #   db.put("mykey", "myvalue", await_durable: false)
    #
    # @example Put with an explicit sequence number
    #   db.put("mykey", "myvalue", seqnum: 42)
    #
    def put(key, value, ttl: nil, await_durable: nil, seqnum: nil)
      opts = {}
      opts[:ttl] = ttl if ttl
      opts[:await_durable] = await_durable unless await_durable.nil?
      opts[:seqnum] = seqnum if seqnum

      if opts.empty?
        _put(key, value)
      else
        _put_with_options(key, value, opts)
      end
    end

    # Delete a key.
    #
    # @param key [String] The key to delete
    # @param await_durable [Boolean] Whether to wait for durability (default: true)
    # @param seqnum [Integer, nil] User-supplied sequence number for this write.
    #   See {#put} for semantics. (Requires SlateDB >= 0.13.0)
    # @return [void]
    #
    # @example Basic delete
    #   db.delete("mykey")
    #
    # @example Delete without waiting for durability
    #   db.delete("mykey", await_durable: false)
    #
    def delete(key, await_durable: nil, seqnum: nil)
      opts = {}
      opts[:await_durable] = await_durable unless await_durable.nil?
      opts[:seqnum] = seqnum if seqnum

      if opts.empty?
        _delete(key)
      else
        _delete_with_options(key, opts)
      end
    end

    # Scan a range of keys.
    #
    # @param start_key [String] The start key (inclusive)
    # @param end_key [String, nil] The end key (exclusive). If nil, scans to end.
    # @param durability_filter [String, nil] Filter by durability level ("remote" or "memory")
    # @param dirty [Boolean, nil] Whether to include uncommitted data
    # @param read_ahead_bytes [Integer, nil] Number of bytes to read ahead
    # @param cache_blocks [Boolean, nil] Whether to cache blocks
    # @param max_fetch_tasks [Integer, nil] Maximum number of fetch tasks
    # @param order [Symbol, String, nil] Iteration order (:asc/:ascending or :desc/:descending)
    # @return [Iterator] An iterator over key-value pairs
    #
    # @example Basic scan
    #   iter = db.scan("a")
    #   while entry = iter.next_entry
    #     key, value = entry
    #     puts "#{key}: #{value}"
    #   end
    #
    # @example Scan with range
    #   iter = db.scan("a", "z")
    #
    # @example Scan with block
    #   db.scan("user:") do |key, value|
    #     puts "#{key}: #{value}"
    #   end
    #
    def scan(start_key, end_key = nil, durability_filter: nil, dirty: nil,
             read_ahead_bytes: nil, cache_blocks: nil, max_fetch_tasks: nil, order: nil, &)
      opts = scan_options(
        durability_filter: durability_filter,
        dirty: dirty,
        read_ahead_bytes: read_ahead_bytes,
        cache_blocks: cache_blocks,
        max_fetch_tasks: max_fetch_tasks,
        order: order
      )

      iter = if opts.empty?
               _scan(start_key, end_key)
             else
               _scan_with_options(start_key, end_key, opts)
             end

      if block_given?
        iter.each(&)
      else
        iter
      end
    end

    # Scan all keys with a given prefix.
    #
    # @param prefix [String] The key prefix to scan
    # @param durability_filter [String, nil] Filter by durability level ("remote" or "memory")
    # @param dirty [Boolean, nil] Whether to include uncommitted data
    # @param read_ahead_bytes [Integer, nil] Number of bytes to read ahead
    # @param cache_blocks [Boolean, nil] Whether to cache blocks
    # @param max_fetch_tasks [Integer, nil] Maximum number of fetch tasks
    # @param order [Symbol, String, nil] Iteration order (:asc/:ascending or :desc/:descending)
    # @param from [String, nil] Inclusive lower bound suffix, appended to the
    #   prefix, to start scanning from (e.g. prefix "user:" with from "100"
    #   starts at "user:100"). Defaults to the start of the prefix.
    # @param to [String, nil] Exclusive upper bound suffix, appended to the
    #   prefix, to stop scanning at. Defaults to the end of the prefix.
    # @return [Iterator] An iterator over key-value pairs
    #
    # @example Scan all user keys
    #   db.scan_prefix("user:") do |key, value|
    #     puts "#{key}: #{value}"
    #   end
    #
    # @example Scan a sub-range within a prefix
    #   # keys "user:100" (inclusive) up to "user:200" (exclusive)
    #   db.scan_prefix("user:", from: "100", to: "200")
    #
    def scan_prefix(prefix, durability_filter: nil, dirty: nil,
                    read_ahead_bytes: nil, cache_blocks: nil, max_fetch_tasks: nil, order: nil,
                    from: nil, to: nil, &)
      opts = scan_options(
        durability_filter: durability_filter,
        dirty: dirty,
        read_ahead_bytes: read_ahead_bytes,
        cache_blocks: cache_blocks,
        max_fetch_tasks: max_fetch_tasks,
        order: order
      )
      opts[:subrange_from] = from if from
      opts[:subrange_to] = to if to

      iter = if opts.empty?
               _scan_prefix(prefix)
             else
               _scan_prefix_with_options(prefix, opts)
             end

      if block_given?
        iter.each(&)
      else
        iter
      end
    end

    def scan_options(durability_filter:, dirty:, read_ahead_bytes:, cache_blocks:,
                     max_fetch_tasks:, order:)
      opts = {}
      opts[:durability_filter] = durability_filter.to_s if durability_filter
      opts[:dirty] = dirty unless dirty.nil?
      opts[:read_ahead_bytes] = read_ahead_bytes if read_ahead_bytes
      opts[:cache_blocks] = cache_blocks unless cache_blocks.nil?
      opts[:max_fetch_tasks] = max_fetch_tasks if max_fetch_tasks
      opts[:order] = order.to_s if order
      opts
    end

    private :scan_options

    # Write a batch of operations atomically.
    #
    # @param batch [WriteBatch] The batch to write
    # @param await_durable [Boolean] Whether to wait for durability (default: true)
    # @param seqnum [Integer, nil] User-supplied sequence number applied to the
    #   batch. See {#put} for semantics. (Requires SlateDB >= 0.13.0)
    # @return [void]
    #
    # @example Write a batch
    #   batch = SlateDb::WriteBatch.new
    #   batch.put("key1", "value1")
    #   batch.put("key2", "value2")
    #   batch.delete("key3")
    #   db.write(batch)
    #
    # @example Using batch block helper
    #   db.batch do |b|
    #     b.put("key1", "value1")
    #     b.put("key2", "value2")
    #   end
    #
    def write(batch, await_durable: nil, seqnum: nil)
      opts = {}
      opts[:await_durable] = await_durable unless await_durable.nil?
      opts[:seqnum] = seqnum if seqnum

      if opts.empty?
        _write(batch)
      else
        _write_with_options(batch, opts)
      end
    end

    # Merge a value into the database.
    #
    # @param key [String] The key to merge into
    # @param value [String] The merge operand to apply
    # @param ttl [Integer, nil] Time-to-live in milliseconds
    # @param await_durable [Boolean] Whether to wait for durability (default: true)
    # @param seqnum [Integer, nil] User-supplied sequence number for this write.
    #   See {#put} for semantics. (Requires SlateDB >= 0.13.0)
    # @return [void]
    #
    # @example Merge with string concatenation operator
    #   db = SlateDb::Database.open("/tmp/mydb", merge_operator: :string_concat)
    #   db.merge("key", "part1")
    #   db.merge("key", "part2")
    #
    def merge(key, value, ttl: nil, await_durable: nil, seqnum: nil)
      opts = {}
      opts[:ttl] = ttl if ttl
      opts[:await_durable] = await_durable unless await_durable.nil?
      opts[:seqnum] = seqnum if seqnum

      if opts.empty?
        _merge(key, value)
      else
        _merge_with_options(key, value, opts)
      end
    end

    # Create and write a batch using a block.
    #
    # @param await_durable [Boolean] Whether to wait for durability (default: true)
    # @param seqnum [Integer, nil] User-supplied sequence number applied to the
    #   batch. See {#put} for semantics. (Requires SlateDB >= 0.13.0)
    # @yield [batch] Yields a WriteBatch to the block
    # @return [void]
    #
    # @example
    #   db.batch do |b|
    #     b.put("key1", "value1")
    #     b.put("key2", "value2")
    #     b.delete("old_key")
    #   end
    #
    def batch(await_durable: nil, seqnum: nil)
      b = WriteBatch.new
      yield b
      write(b, await_durable: await_durable, seqnum: seqnum)
    end

    # Begin a new transaction.
    #
    # @param isolation [Symbol, String] Isolation level (:snapshot or :serializable)
    # @yield [txn] If a block is given, yields the transaction and auto-commits/rollbacks
    # @return [Transaction, Object] The transaction (or block result if block given)
    #
    # @example Manual transaction management
    #   txn = db.begin_transaction
    #   txn.put("key", "value")
    #   txn.commit
    #
    # @example Block-based transaction (auto-commit)
    #   db.transaction do |txn|
    #     txn.put("key", "value")
    #     txn.get("other_key")
    #   end # automatically committed
    #
    # @example Serializable isolation
    #   db.transaction(isolation: :serializable) do |txn|
    #     val = txn.get("counter")
    #     txn.put("counter", (val.to_i + 1).to_s)
    #   end
    #
    def begin_transaction(isolation: nil)
      isolation_str = isolation&.to_s
      _begin_transaction(isolation_str)
    end

    # Execute a block within a transaction.
    #
    # The transaction is automatically committed if the block succeeds,
    # or rolled back if an exception is raised.
    #
    # @param isolation [Symbol, String] Isolation level (:snapshot or :serializable)
    # @yield [txn] Yields the transaction to the block
    # @return [Object] The result of the block
    #
    # @example
    #   result = db.transaction do |txn|
    #     old_val = txn.get("counter") || "0"
    #     new_val = (old_val.to_i + 1).to_s
    #     txn.put("counter", new_val)
    #     new_val
    #   end
    #
    def transaction(isolation: nil)
      txn = begin_transaction(isolation: isolation)
      begin
        result = yield txn
        txn.commit
        result
      rescue StandardError
        begin
          txn.rollback
        rescue StandardError
          nil
        end
        raise
      end
    end

    # Create a snapshot for consistent reads.
    #
    # @yield [snapshot] If a block is given, yields the snapshot and auto-closes
    # @return [Snapshot, Object] The snapshot (or block result if block given)
    #
    # @example Manual snapshot management
    #   snapshot = db.snapshot
    #   snapshot.get("key")
    #   snapshot.close
    #
    # @example Block-based snapshot (auto-close)
    #   db.snapshot do |snap|
    #     snap.get("key1")
    #     snap.get("key2")
    #   end # automatically closed
    #
    def snapshot
      snap = _snapshot

      if block_given?
        begin
          yield snap
        ensure
          begin
            snap.close
          rescue StandardError
            nil
          end
        end
      else
        snap
      end
    end

    # Create a checkpoint of the database.
    #
    # @param lifetime [Integer, nil] Checkpoint lifetime in milliseconds
    # @param name [String, nil] Optional name for the checkpoint
    # @param scope [Symbol, String] :durable (default) captures durable writes;
    #   :all also flushes pending writes before storing the checkpoint.
    # @return [Hash] Hash with :id (UUID string) and :manifest_id (integer)
    #
    # @example Create a named checkpoint
    #   checkpoint = db.create_checkpoint(name: "before-migration")
    #   puts "Checkpoint ID: #{checkpoint[:id]}"
    #
    # @example Create a checkpoint with lifetime
    #   checkpoint = db.create_checkpoint(lifetime: 3600_000) # 1 hour
    #
    def create_checkpoint(lifetime: nil, name: nil, scope: :durable)
      opts = { scope: scope.to_s }
      opts[:lifetime] = lifetime if lifetime
      opts[:name] = name if name
      _create_checkpoint(opts)
    end

    # Start a checkpoint without waiting for it to be stored.
    #
    # With scope: :all, captures writes completed before this call and excludes
    # writes started after it returns. Writes during the call may be included.
    # Options match {#create_checkpoint}. Dropping the handle does not cancel it.
    # @return [CheckpointHandle] #id is available immediately; #wait returns the
    #   :id/:manifest_id hash once stored and consumes the handle. A second wait
    #   raises ClosedError. #id remains available after waiting.
    def begin_checkpoint(lifetime: nil, name: nil, scope: :durable)
      opts = { scope: scope.to_s, lifetime: lifetime, name: name }.compact
      _begin_checkpoint(opts)
    end

    # Get database metrics registry.
    #
    # @return [Metrics] Metrics registry
    def metrics
      _metrics
    end

    # Flush in-memory writes to object storage.
    #
    # With no arguments this flushes pending writes durably, matching the
    # previous behavior. Pass +flush_type+ to control what is flushed
    # (SlateDB >= 0.16.0).
    #
    # @param flush_type [Symbol, String, nil] Which data to flush: :wal to flush
    #   the write-ahead log, or :memtable to freeze and flush memtable entries
    #   to object storage. When nil (the default), SlateDB flushes the WAL if
    #   enabled, otherwise the memtable.
    # @return [void]
    #
    # @example Flush pending writes
    #   db.flush
    #
    # @example Explicitly flush the WAL
    #   db.flush(flush_type: :wal)
    #
    def flush(flush_type: nil)
      if flush_type.nil?
        _flush
      else
        _flush_with_options(flush_type.to_s)
      end
    end

    # Close the database.
    #
    # By default the active memtable is flushed before closing (matching the
    # previous behavior). Pass +flush: false+ to close without a final flush,
    # in which case writes that are not yet durable may be lost
    # (SlateDB >= 0.16.0).
    #
    # @param flush [Boolean] Whether to flush before closing (default: true)
    # @param flush_type [Symbol, String, nil] When flushing, which data to
    #   flush: :wal or :memtable. Defaults to :memtable. Ignored when
    #   +flush: false+.
    # @return [void]
    #
    # @example Close (flushing the memtable first)
    #   db.close
    #
    # @example Close without flushing
    #   db.close(flush: false)
    #
    # @example Flush the WAL before closing
    #   db.close(flush_type: :wal)
    #
    def close(flush: true, flush_type: nil)
      if !flush
        _close_with_options(nil)
      elsif flush_type.nil?
        _close
      else
        _close_with_options(flush_type.to_s)
      end
    end
  end
end
