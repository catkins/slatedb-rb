# frozen_string_literal: true

module SlateDb
  class ObjectStoreMirror
    def self.new(url:, directory:, download_concurrency: 8, max_retries: nil)
      _new(url, directory, { download_concurrency: download_concurrency, max_retries: max_retries }.compact)
    end
  end
end
