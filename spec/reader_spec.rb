# frozen_string_literal: true

require "spec_helper"
require "securerandom"

RSpec.describe SlateDb::Reader do
  let(:db_path) { "test_reader_#{SecureRandom.hex(8)}" }

  after do
    # Clean up any open handles
    GC.start
  end

  describe ".open" do
    # NOTE: Reader requires a persistent object store (not in-memory) to work properly
    # because it needs to read manifests written by a Database instance.
    # These tests verify the basic API structure.

    it "requires an initialized database" do
      # Reader cannot open a path with no manifest
      expect do
        SlateDb::Reader.open("nonexistent_path_#{SecureRandom.hex(8)}")
      end.to raise_error(SlateDb::DataError)
    end

    # Requires a persistent (file://) object store so the Database's manifest
    # and SSTs are visible to a separate Reader handle.
    context "with a persistent object store" do
      around do |example|
        Dir.mktmpdir("slatedb-reader-test") do |dir|
          @dir = dir
          @url = "file://#{dir}/store"
          @path = "reader_db_#{SecureRandom.hex(8)}"
          example.run
        end
      end

      before do
        SlateDb::Database.open(@path, url: @url) do |db|
          db.put("key", "value")
          db.flush
        end
      end

      it "reads data written by a Database" do
        SlateDb::Reader.open(@path, url: @url) do |reader|
          expect(reader.get("key")).to eq("value")
        end
      end

      [false, true].each do |follow_latest|
        it "refreshes durable WAL writes with follow_latest: #{follow_latest}" do
          SlateDb::Database.open(@path, url: @url) do |db|
            SlateDb::Reader.open(@path, url: @url, follow_latest: follow_latest,
                                        manifest_poll_interval: 60_000) do |reader|
              reader.refresh
              db.put("key", "refreshed")
              db.put("new-key", "new-value")
              db.flush(flush_type: :wal)

              expect(reader.get("key")).to eq("value")
              expect(reader.get("new-key")).to be_nil
              expect(reader.refresh).to be_nil
              expect(reader.get("key")).to eq("refreshed")
              expect(reader.get("new-key")).to eq("new-value")

              db.delete("key")
              reader.refresh
              expect(reader.get("key")).to be_nil
            end
          end
        end
      end

      it "rejects refresh after the reader is closed" do
        SlateDb::Reader.open(@path, url: @url) do |reader|
          reader.close
          expect { reader.refresh }.to raise_error(SlateDb::ClosedError)
        end
      end

      it "uses the configured merge operator when replaying WAL operands" do
        SlateDb::Database.open(@path, url: @url, merge_operator: :concat) do |db|
          db.put("merged", "base")
          db.merge("merged", "-first")
          db.merge("merged", "-second")
          db.flush(flush_type: :wal)

          SlateDb::Reader.open(@path, url: @url, merge_operator: :concat) do |reader|
            expect(reader.get("merged")).to eq("base-first-second")
          end
        end
      end

      it "rejects unknown merge operators instead of silently ignoring them" do
        expect { SlateDb::Reader.open(@path, url: @url, merge_operator: :unknown) }
          .to raise_error(SlateDb::InvalidArgumentError, /invalid merge_operator/)
      end

      it "scans persisted ranges and prefix subranges in descending order" do
        SlateDb::Database.open(@path, url: @url) do |db|
          %w[user:1 user:2 user:3 user:4 user:5].each { |key| db.put(key, "old") }
          db.flush(flush_type: :memtable)
          db.put("user:2", "updated")
          db.delete("user:3")
          db.flush(flush_type: :memtable)
        end

        SlateDb::Reader.open(@path, url: @url) do |reader|
          expected = [["user:4", "old"], ["user:2", "updated"]]
          expect(reader.scan("user:2", "user:5", order: :desc).to_a).to eq(expected)

          entries = []
          reader.scan_prefix("user:", from: "2", to: "5", order: "descending") do |key, value|
            entries << [key, value]
          end
          expect(entries).to eq(expected)
          expect(reader.scan("user:2", "user:5", order: :asc).to_a).to eq(expected.reverse)
        end
      end

      it "rejects invalid scan orders" do
        SlateDb::Reader.open(@path, url: @url) do |reader|
          expect { reader.scan("a", order: :sideways) }.to raise_error(SlateDb::InvalidArgumentError)
          expect { reader.scan_prefix("a", order: :sideways) }.to raise_error(SlateDb::InvalidArgumentError)
        end
      end

      # SlateDB 0.15.0 replaced the reader's Option<checkpoint_id> with an explicit
      # DbReaderMode. follow_latest selects DbReaderMode::FollowLatest, which tails the
      # latest manifest without creating a checkpoint.
      it "reads the latest committed state with follow_latest (SlateDB >= 0.15.0)" do
        # Commit a newer value after the initial write from the before hook.
        SlateDb::Database.open(@path, url: @url) do |db|
          db.put("key", "latest")
          db.flush
        end

        # FollowLatest follows the newest manifest, so it observes the latest write.
        SlateDb::Reader.open(@path, url: @url, follow_latest: true) do |reader|
          expect(reader.get("key")).to eq("latest")
        end
      end

      it "reads pinned to a specific checkpoint" do
        checkpoint = nil
        SlateDb::Database.open(@path, url: @url) do |db|
          db.put("key", "checkpointed")
          db.flush
          checkpoint = db.create_checkpoint
          # Diverge from the checkpoint after capturing it. A reader pinned to the
          # checkpoint must NOT observe this later write.
          db.put("key", "after-checkpoint")
          db.flush
        end

        # Pinned to the checkpoint: sees the state captured at creation time.
        SlateDb::Reader.open(@path, url: @url, checkpoint_id: checkpoint[:id]) do |reader|
          expect(reader.get("key")).to eq("checkpointed")
          expect { reader.refresh }.to raise_error(SlateDb::InvalidArgumentError, /pinned/)
          expect(reader.get("key")).to eq("checkpointed")
        end

        # By contrast, the default (managed-checkpoint) reader follows the latest
        # state, proving the checkpoint_id actually pinned the reader above.
        SlateDb::Reader.open(@path, url: @url) do |reader|
          expect(reader.get("key")).to eq("after-checkpoint")
        end
      end

      it "rejects checkpoint_id combined with follow_latest" do
        expect do
          SlateDb::Reader.open(@path, url: @url,
                                      checkpoint_id: SecureRandom.uuid,
                                      follow_latest: true)
        end.to raise_error(SlateDb::InvalidArgumentError, /mutually exclusive/)
      end

      it "raises on an invalid checkpoint_id" do
        expect do
          SlateDb::Reader.open(@path, url: @url, checkpoint_id: "not-a-uuid")
        end.to raise_error(SlateDb::InvalidArgumentError, /invalid checkpoint_id/)
      end

      it "rejects removed disk-cache keywords instead of silently ignoring them" do
        [{ cache_root: @dir }, { max_open_file_handles: 16 }].each do |opts|
          expect { SlateDb::Reader.open(@path, url: @url, **opts) }
            .to raise_error(ArgumentError, /unknown keyword/)
        end
      end
    end
  end

  describe "API structure" do
    it "has the expected class methods" do
      expect(SlateDb::Reader).to respond_to(:open)
    end

    # NOTE: Instance method tests would require a real persistent storage backend
  end

  describe "read-only behavior" do
    it "does not define write methods" do
      # Verify the Reader class doesn't have write methods defined
      expect(SlateDb::Reader.instance_methods).not_to include(:put)
      expect(SlateDb::Reader.instance_methods).not_to include(:delete)
      expect(SlateDb::Reader.instance_methods).not_to include(:write)
    end

    it "defines read methods" do
      expect(SlateDb::Reader.instance_methods).to include(:get)
      expect(SlateDb::Reader.instance_methods).to include(:scan)
      expect(SlateDb::Reader.instance_methods).to include(:close)
    end
  end
end
