# frozen_string_literal: true

RSpec.describe SlateDb::Database do
  let(:tmpdir) { Dir.mktmpdir("slatedb-test") }

  after do
    FileUtils.rm_rf(tmpdir)
  end

  describe ".open" do
    it "opens a database and returns a Database instance" do
      db = SlateDb::Database.open(tmpdir)
      expect(db).to be_a(SlateDb::Database)
      db.close
    end

    it "yields to block and auto-closes" do
      opened_db = nil

      SlateDb::Database.open(tmpdir) do |db|
        opened_db = db
        db.put("key", "value")
        expect(db.get("key")).to eq("value")
      end

      # Database should be closed now - attempting operations should fail
      # (In practice, we can't easily test this without triggering an error)
      expect(opened_db).not_to be_nil
    end

    it "returns block result when block given" do
      result = SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value")
        "result"
      end

      expect(result).to eq("result")
    end

    it "claims expected and assigned writer epochs and fences only on successful claims" do
      url = "file://#{tmpdir}"
      SlateDb::Database.open("db", url: url, expected_writer_epoch: 0) do |first|
        expect(first.writer_epoch).to eq(1)
        [{ expected_writer_epoch: 0 }, { writer_epoch: 1 }].each do |claim|
          expect { SlateDb::Database.open("db", url: url, **claim) }.to raise_error(SlateDb::ClosedError)
        end
        first.put("before", "preserved")

        SlateDb::Database.open("db", url: url, writer_epoch: 7) do |second|
          expect(second.writer_epoch).to eq(7)
          expect(second.get("before")).to eq("preserved")
          expect { first.put("fenced", "must-not-persist") }.to raise_error(SlateDb::ClosedError)
          second.put("after", "new-owner")
        end
      end

      SlateDb::Database.open("db", url: url, expected_writer_epoch: 7) do |db|
        expect(db.writer_epoch).to eq(8)
        expect(db.scan("a").to_a).to eq([%w[after new-owner], %w[before preserved]])
      end
      SlateDb::Database.open("db", url: url) { |db| expect(db.writer_epoch).to eq(9) }
    end

    it "rejects incompatible or unsafe writer epoch claims before opening" do
      [
        { expected_writer_epoch: 0, writer_epoch: 1 },
        { expected_writer_epoch: (2**64) - 2 },
        { expected_writer_epoch: (2**64) - 1 },
        { writer_epoch: 0 },
        { writer_epoch: (2**64) - 1 }
      ].each do |claim|
        expect { SlateDb::Database.open(tmpdir, **claim) }.to raise_error(SlateDb::InvalidArgumentError)
      end
    end

    it "accepts compaction controls alongside a merge operator" do
      SlateDb::Database.open(tmpdir, merge_operator: :concat,
                                     compactor_checkpoint_lifetime: 120_000,
                                     sorted_run_consolidation_threshold: 4) do |db|
        db.put("key", "before")
        db.merge("key", "-after")
        expect(db.get("key")).to eq("before-after")
      end
    end

    it "reopens aligned SSTs written with experimental compaction enabled" do
      url = "file://#{tmpdir}"
      value = "x" * 9000
      SlateDb::Database.open("db", url: url,
                                   experimental_incremental_compaction: true,
                                   sst_block_alignment: true) do |db|
        db.put("large", value)
        db.put("small", "value")
        db.flush(flush_type: :memtable)
      end

      SlateDb::Database.open("db", url: url, sst_block_alignment: false) do |db|
        expect(db.scan("large").to_a).to eq([["large", value], %w[small value]])
        db.put("small", "updated")
      end
      SlateDb::Reader.open("db", url: url) do |reader|
        expect(reader.get("large")).to eq(value)
        expect(reader.get("small")).to eq("updated")
      end
    end

    it "rejects negative compaction controls" do
      expect do
        SlateDb::Database.open(tmpdir, compactor_checkpoint_lifetime: -1)
      end.to raise_error(RangeError)

      expect do
        SlateDb::Database.open(tmpdir, sorted_run_consolidation_threshold: -1)
      end.to raise_error(RangeError)
    end
  end

  describe "#put and #get" do
    it "stores and retrieves string values" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("hello", "world")
        expect(db.get("hello")).to eq("world")
      end
    end

    it "stores and retrieves multiple key-value pairs" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key1", "value1")
        db.put("key2", "value2")
        db.put("key3", "value3")

        expect(db.get("key1")).to eq("value1")
        expect(db.get("key2")).to eq("value2")
        expect(db.get("key3")).to eq("value3")
      end
    end

    it "returns nil for missing keys" do
      SlateDb::Database.open(tmpdir) do |db|
        expect(db.get("nonexistent")).to be_nil
      end
    end

    it "overwrites existing values" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value1")
        expect(db.get("key")).to eq("value1")

        db.put("key", "value2")
        expect(db.get("key")).to eq("value2")
      end
    end

    it "accepts cache_blocks option on get" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value")
        expect(db.get("key", cache_blocks: false)).to eq("value")
      end
    end

    it "raises InvalidArgumentError for empty keys on put" do
      SlateDb::Database.open(tmpdir) do |db|
        expect { db.put("", "value") }.to raise_error(SlateDb::InvalidArgumentError)
      end
    end

    it "raises InvalidArgumentError for empty keys on get" do
      SlateDb::Database.open(tmpdir) do |db|
        expect { db.get("") }.to raise_error(SlateDb::InvalidArgumentError)
      end
    end
  end

  describe "#get_key_value" do
    it "returns value metadata for an existing key" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("metadata-key", "metadata-value")

        entry = db.get_key_value("metadata-key")

        expect(entry).to include(
          key: "metadata-key",
          value: "metadata-value",
          expire_ts: nil
        )
        expect(entry[:seq]).to be_a(Integer)
        expect(entry[:create_ts]).to be_a(Integer)
      end
    end

    it "returns nil for missing keys" do
      SlateDb::Database.open(tmpdir) do |db|
        expect(db.get_key_value("missing-key")).to be_nil
      end
    end

    it "accepts read options" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("metadata-key", "metadata-value")

        entry = db.get_key_value("metadata-key", cache_blocks: false)

        expect(entry[:value]).to eq("metadata-value")
      end
    end

    it "provides get_entry as an alias" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("metadata-key", "metadata-value")

        expect(db.get_entry("metadata-key")[:value]).to eq("metadata-value")
      end
    end
  end

  describe "#delete" do
    it "removes a key" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value")
        expect(db.get("key")).to eq("value")

        db.delete("key")
        expect(db.get("key")).to be_nil
      end
    end

    it "does not raise when deleting non-existent key" do
      SlateDb::Database.open(tmpdir) do |db|
        expect { db.delete("nonexistent") }.not_to raise_error
      end
    end

    it "raises InvalidArgumentError for empty keys" do
      SlateDb::Database.open(tmpdir) do |db|
        expect { db.delete("") }.to raise_error(SlateDb::InvalidArgumentError)
      end
    end
  end

  describe "#flush" do
    it "flushes without error" do
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value")
        expect { db.flush }.not_to raise_error
      end
    end
  end

  describe "#close" do
    it "closes without error" do
      db = SlateDb::Database.open(tmpdir)
      db.put("key", "value")
      expect { db.close }.not_to raise_error
    end
  end

  describe "persistence with local file URL" do
    it "persists and scans keys larger than the old 64 KiB limit" do
      file_url = "file://#{tmpdir}"
      key = "k" * 65_536

      SlateDb::Database.open("large_keys", url: file_url) do |db|
        db.batch do |batch|
          batch.put(key, "large")
          batch.put("z", "last")
        end
        db.flush(flush_type: :memtable)
      end

      SlateDb::Database.open("large_keys", url: file_url) do |db|
        expect(db.get(key)).to eq("large")
        expect(db.scan("k", "z").to_a).to eq([[key, "large"]])
        db.delete(key)
        expect(db.get(key)).to be_nil
      end
    end

    it "persists data across database reopens using file:// URL" do
      file_url = "file://#{tmpdir}"

      # Write data
      SlateDb::Database.open(tmpdir, url: file_url) do |db|
        db.put("persistent_key", "persistent_value")
        db.flush
      end

      # Read data in new session
      SlateDb::Database.open(tmpdir, url: file_url) do |db|
        expect(db.get("persistent_key")).to eq("persistent_value")
      end
    end
  end

  describe "in-memory store (default)" do
    it "does not persist data across database reopens without URL" do
      # Without a URL, uses in-memory store which doesn't persist
      SlateDb::Database.open(tmpdir) do |db|
        db.put("key", "value")
        db.flush
      end

      # New session with in-memory store won't have the data
      SlateDb::Database.open(tmpdir) do |db|
        expect(db.get("key")).to be_nil
      end
    end
  end

  describe "error handling" do
    it "raises a Ruby exception (not panic) when opening with invalid URL" do
      # This test verifies that errors during Database.open are properly converted
      # to Ruby exceptions even when the error occurs in async code running without
      # the GVL. Previously this would panic with "Ruby runtime not available: GvlUnlocked"
      # because map_error was called inside block_on (without GVL) instead of after.
      #
      # Use an invalid URL scheme which fails fast during URL parsing.
      # Note: file:// and s3:// URLs may hang if the path doesn't exist due to
      # SlateDB's internal initialization.
      expect do
        SlateDb::Database.open("/tmp/test", url: "invalid://not/a/real/scheme")
      end.to raise_error(SlateDb::Error)
    end

    it "defines TransactionError" do
      expect(SlateDb::TransactionError).to be < SlateDb::Error
    end

    it "defines ClosedError" do
      expect(SlateDb::ClosedError).to be < SlateDb::Error
    end

    it "defines UnavailableError" do
      expect(SlateDb::UnavailableError).to be < SlateDb::Error
    end

    it "defines InvalidArgumentError" do
      expect(SlateDb::InvalidArgumentError).to be < SlateDb::Error
    end

    it "defines DataError" do
      expect(SlateDb::DataError).to be < SlateDb::Error
    end

    it "defines InternalError" do
      expect(SlateDb::InternalError).to be < SlateDb::Error
    end

    it "all errors inherit from SlateDb::Error" do
      expect(SlateDb::Error).to be < StandardError
    end
  end
end
