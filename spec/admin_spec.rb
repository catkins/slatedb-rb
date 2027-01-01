# frozen_string_literal: true

require "spec_helper"
require "securerandom"
require "json"

RSpec.describe SlateDb::Admin do
  let(:db_path) { "test_admin_#{SecureRandom.hex(8)}" }

  after do
    # Clean up any open handles
    GC.start
  end

  describe ".new" do
    it "creates an admin handle" do
      admin = SlateDb::Admin.new(db_path)
      expect(admin).to be_a(SlateDb::Admin)
    end

    it "accepts bounded retry limits, including zero" do
      [0, 2, 4_294_967_295].each do |limit|
        admin = SlateDb::Admin.new(db_path, object_store_max_retries: limit)
        expect(JSON.parse(admin.list_manifests)).to eq([])
      end
    end

    it "rejects retry limits outside the unsigned 32-bit range" do
      [-1, 4_294_967_296].each do |limit|
        expect { SlateDb::Admin.new(db_path, object_store_max_retries: limit) }
          .to raise_error(RangeError)
      end
    end
  end

  describe "#read_manifest" do
    it "returns nil when no manifests exist" do
      admin = SlateDb::Admin.new("nonexistent_#{SecureRandom.hex(8)}")
      result = admin.read_manifest
      expect(result).to be_nil
    end

    it "accepts an optional manifest id parameter" do
      admin = SlateDb::Admin.new(db_path)
      # Should not raise error
      expect { admin.read_manifest(nil) }.not_to raise_error
      expect { admin.read_manifest(1) }.not_to raise_error
    end
  end

  describe "#list_manifests" do
    it "returns a JSON string" do
      admin = SlateDb::Admin.new(db_path)
      json = admin.list_manifests

      expect(json).to be_a(String)
      parsed = JSON.parse(json)
      expect(parsed).to be_a(Array)
    end

    it "supports range filtering" do
      admin = SlateDb::Admin.new(db_path)

      # All these should work without error
      expect { admin.list_manifests }.not_to raise_error
      expect { admin.list_manifests(start: 0) }.not_to raise_error
      expect { admin.list_manifests(end_id: 100) }.not_to raise_error
      expect { admin.list_manifests(start: 0, end_id: 100) }.not_to raise_error
    end
  end

  describe "#list_checkpoints" do
    it "requires an initialized manifest" do
      admin = SlateDb::Admin.new(db_path)
      # list_checkpoints requires an existing manifest
      expect { admin.list_checkpoints }.to raise_error(RuntimeError, /manifest/)
    end

    it "accepts name parameter" do
      # Verify the method signature accepts the name parameter
      admin = SlateDb::Admin.new(db_path)
      # Will fail due to no manifest, but method signature should be correct
      expect { admin.list_checkpoints(name: "test") }.to raise_error(RuntimeError, /manifest/)
    end
  end

  describe "#refresh_checkpoint" do
    it "raises error for invalid UUID" do
      admin = SlateDb::Admin.new(db_path)
      expect { admin.refresh_checkpoint("invalid-uuid") }.to raise_error(SlateDb::InvalidArgumentError)
    end

    it "accepts valid UUID format" do
      admin = SlateDb::Admin.new(db_path)
      valid_uuid = "00000000-0000-0000-0000-000000000000"
      # This will fail because checkpoint doesn't exist, but UUID parsing should work
      expect { admin.refresh_checkpoint(valid_uuid) }.to raise_error(SlateDb::Error)
    end
  end

  describe "#delete_checkpoint" do
    it "raises error for invalid UUID" do
      admin = SlateDb::Admin.new(db_path)
      expect { admin.delete_checkpoint("invalid-uuid") }.to raise_error(SlateDb::InvalidArgumentError)
    end

    it "accepts valid UUID format" do
      admin = SlateDb::Admin.new(db_path)
      valid_uuid = "00000000-0000-0000-0000-000000000000"
      # This will fail because checkpoint doesn't exist, but UUID parsing should work
      expect { admin.delete_checkpoint(valid_uuid) }.to raise_error(SlateDb::Error)
    end
  end

  describe "#run_gc" do
    it "runs without error on empty database" do
      admin = SlateDb::Admin.new(db_path)
      # GC on empty/new database should work
      expect { admin.run_gc }.not_to raise_error
    end
  end

  # delete_db was introduced in SlateDB 0.16.0. It needs a persistent
  # (file://) object store so the Admin handle sees the objects a Database
  # wrote.
  describe "#delete_db" do
    around do |example|
      Dir.mktmpdir("slatedb-delete-db-test") do |dir|
        @url = "file://#{dir}/store"
        @path = "delete_db_#{SecureRandom.hex(8)}"
        example.run
      end
    end

    before do
      SlateDb::Database.open(@path, url: @url) do |db|
        db.put("key", "value")
        db.flush
      end
    end

    it "performs a dry run by default without deleting objects" do
      admin = SlateDb::Admin.new(@path, url: @url)
      would_delete = admin.delete_db

      expect(would_delete).to be_an(Array)
      expect(would_delete).not_to be_empty
      expect(would_delete).to all(be_a(String))

      # Dry run leaves the database intact: the same objects are still reported.
      expect(admin.delete_db.size).to eq(would_delete.size)
    end

    it "deletes objects when confirm: true and is idempotent" do
      admin = SlateDb::Admin.new(@path, url: @url)
      deleted = admin.delete_db(confirm: true)

      expect(deleted).to be_an(Array)
      expect(deleted).not_to be_empty

      # After deletion, a subsequent dry run finds nothing left to delete.
      expect(admin.delete_db).to eq([])
      # A repeated confirmed delete is a harmless no-op.
      expect { admin.delete_db(confirm: true) }.not_to raise_error
    end
  end

  describe "API structure" do
    it "has the expected instance methods" do
      expect(SlateDb::Admin.instance_methods).to include(:read_manifest)
      expect(SlateDb::Admin.instance_methods).to include(:list_manifests)
      expect(SlateDb::Admin.instance_methods).to include(:create_checkpoint)
      expect(SlateDb::Admin.instance_methods).to include(:list_checkpoints)
      expect(SlateDb::Admin.instance_methods).to include(:refresh_checkpoint)
      expect(SlateDb::Admin.instance_methods).to include(:delete_checkpoint)
      expect(SlateDb::Admin.instance_methods).to include(:run_gc)
      expect(SlateDb::Admin.instance_methods).to include(:delete_db)
    end
  end
end
