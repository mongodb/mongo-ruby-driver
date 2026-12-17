# frozen_string_literal: true

module Unified
  module Assertions
    include RSpec::Matchers

    def assert_result_matches(actual, expected)
      if expected.is_a?(Hash)
        if expected.keys == [ '$$unsetOrMatches' ]
          assert_result_matches(actual, UsingHash[expected.values.first])
        else
          use_all(expected, 'expected result', expected) do |expected|
            %w[deleted inserted matched modified upserted].each do |k|
              next unless (count = expected.use("#{k}Count"))

              next unless count.is_a?(Hash) || count > 0

              actual_count = case actual
                             when Mongo::BulkWrite::Result, Mongo::Operation::Delete::Result, Mongo::Operation::Update::Result
                               actual.send("#{k}_count")
                             else
                               actual["n_#{k}"]
                             end
              assert_value_matches(actual_count, count, "#{k} count")
            end
            %w[inserted upserted].each do |k|
              expected_v = expected.use("#{k}Ids")
              next unless expected_v

              actual_v = case actual
                         when Mongo::BulkWrite::Result, Mongo::Operation::Update::Result
                           # Ruby driver returns inserted ids as an array of ids.
                           # The yaml file specifies them as a map from operation.
                           if expected_v.is_a?(Hash) && expected_v.keys == %w[$$unsetOrMatches]
                             expected_v = expected_v.values.first.values
                           elsif expected_v.is_a?(Hash)
                             expected_v = expected_v.values
                           end
                           actual.send("#{k}_ids")
                         else
                           actual["#{k}_ids"]
                         end
              if expected_v
                if expected_v.empty?
                  raise Error::ResultMismatch, 'Actual not empty' if actual_v && !actual_v.empty?
                elsif actual_v != expected_v
                  raise Error::ResultMismatch, "Mismatch: actual #{actual_v}, expected #{expected_v}"
                end
              end
            end

            %w[acknowledged].each do |k|
              expected_v = expected.use(k)
              next unless expected_v

              actual_v = case actual
                         when Mongo::BulkWrite::Result, Mongo::Operation::Result
                           if expected_v.is_a?(Hash) && expected_v.keys == %w[$$unsetOrMatches]
                             expected_v = expected_v.values.first
                           end
                           actual.send("#{k}?")
                         else
                           actual[k]
                         end
              if expected_v
                if expected_v.empty?
                  raise Error::ResultMismatch, 'Actual not empty' if actual_v && !actual_v.empty?
                elsif actual_v != expected_v
                  raise Error::ResultMismatch, "Mismatch: actual #{actual_v}, expected #{expected_v}"
                end
              end
            end

            %w[bulkWriteResult].each do |k|
              expected_v = expected.use(k)
              next unless expected_v

              actual_v = case actual
                         when Mongo::Crypt::RewrapManyDataKeyResult
                           actual.send(Utils.underscore(k))
                         else
                           raise Error::ResultMismatch, "Mismatch: actual #{actual_v}, expected #{expected_v}"
                         end
              if expected_v
                if expected_v.empty?
                  raise Error::ResultMismatch, 'Actual not empty' if actual_v && !actual_v.empty?
                else
                  %w[deleted inserted matched modified upserted].each do |k|
                    next unless (count = expected_v.use("#{k}Count"))

                    if count.is_a?(Hash) || count > 0
                      actual_count = actual_v.send("#{k}_count")
                      assert_value_matches(actual_count, count, "#{k} count")
                    end
                  end
                end
              end
            end
            assert_matches(actual, expected, 'result')
            expected.clear
          end
        end
      else
        assert_matches(actual, expected, 'result')
      end
    end

    def assert_outcome
      return unless outcome

      client = ClientRegistry.instance.global_client('root_authorized')
      outcome.each do |spec|
        spec = UsingHash[spec]
        collection = client.use(spec.use!('databaseName'))[spec.use!('collectionName')]
        expected_docs = spec.use!('documents')
        actual_docs = collection.find({}, sort: { _id: 1 }).to_a
        assert_documents_match(actual_docs, expected_docs)
        raise NotImplementedError, "Unhandled keys: #{spec}" unless spec.empty?
      end
    end

    def assert_documents_match(actual, expected)
      unless actual.length == expected.length
        raise Error::ResultMismatch,
              "Unexpected number of documents: expected #{expected.length}, actual #{actual.length}"
      end

      actual.each_with_index do |document, index|
        assert_matches(document, expected[index], "document ##{index}")
      end
    end

    def assert_document_matches(actual, expected, msg, as_root: false)
      if !as_root && actual.keys.to_set != expected.keys.to_set
        raise Error::ResultMismatch, "#{msg} keys do not match: expected #{expected.keys}, actual #{actual.keys}"
      end

      expected.each do |key, expected_value|
        raise Error::ResultMismatch, "#{msg} has no key #{key}: #{actual}" unless actual.key?(key)

        actual_value = actual[key]
        assert_value_matches(actual_value, expected_value, "#{msg} key #{key}")
      end
    end

    def assert_events
      return unless @expected_events

      @expected_events.each do |spec|
        spec = UsingHash[spec]
        client_id = spec.use!('client')
        client = entities.get(:client, client_id)
        subscriber = @subscribers.fetch(client)
        expected_events = spec.use!('events')
        ignore_extra_events = if (ignore = spec.use('ignoreExtraEvents'))
                                # Ruby treats 0 as truthy, whereas the spec tests use it as falsy.
                                (ignore == 0) ? false : ignore
                              else
                                false
                              end
        actual_events = subscriber.wanted_events(@observe_sensitive[client_id])
        case spec.use('eventType')
        when nil, 'command'
          actual_events.select! do |event|
            event.class.name.sub(/.*::/, '') =~ /^Command/
          end
        when 'cmap'
          actual_events.select! do |event|
            event.class.name.sub(/.*::/, '') =~ /^(?:Pool|Connection)/
          end
        when 'sdam'
          actual_events.select! do |event|
            event.class.name.sub(/.*::/, '') =~ /^(?:Server|Topology)/
          end
        end

        if (!ignore_extra_events && actual_events.length != expected_events.length) ||
           (ignore_extra_events && actual_events.length < expected_events.length)
          raise Error::ResultMismatch,
                "Event count mismatch: expected #{expected_events.length}, actual #{actual_events.length}\nExpected: #{expected_events}\nActual: #{actual_events}"
        end

        expected_events.each_with_index do |event, i|
          assert_event_matches(actual_events[i], event)
        end
        raise NotImplementedError, "Unhandled keys: #{spec}" unless spec.empty?
      end
    end

    def assert_event_matches(actual, expected)
      assert_eq(expected.keys.length, 1, "Expected event must have one key: #{expected}")
      expected_name, spec = expected.first
      spec = UsingHash[spec]
      expected_name = expected_name.sub(/Event$/, '').sub(/^(.)/) { ::Regexp.last_match(1).upcase }
      assert_eq(actual.class.name.sub(/.*::/, ''), expected_name, 'Event name does not match')
      actual.service_id.should_not be_nil if spec.use('hasServiceId')
      actual.server_connection_id.should_not be_nil if spec.use('hasServerConnectionId')
      if (db_name = spec.use('databaseName'))
        assert_eq(actual.database_name, db_name, 'Database names differ')
      end
      if (command_name = spec.use('commandName'))
        assert_eq(actual.command_name, command_name, 'Command names differ')
      end
      if (command = spec.use('command'))
        assert_matches(actual.command, command, 'Commands differ')
      end
      if (reply = spec.use('reply'))
        assert_matches(actual.reply, reply, 'Command reply does not match expectation')
      end
      if (interrupt_in_use_connections = spec.use('interruptInUseConnections'))
        assert_matches(actual.options[:interrupt_in_use_connections], interrupt_in_use_connections,
                       'Command interrupt_in_use_connections does not match expectation')
      end
      unless (awaited = spec.use('awaited')).nil?
        assert_eq(actual.awaited?, awaited, 'Event awaited does not match expectation')
      end
      if (reason = spec.use('reason'))
        assert_eq(actual.reason.to_s, reason.to_s, 'Event reason does not match expectation')
      end
      return if spec.empty?

      raise NotImplementedError, "Unhandled keys: #{spec}"
    end

    def assert_eq(actual, expected, msg)
      return if expected == actual

      raise Error::ResultMismatch, "#{msg}: expected #{expected}, actual #{actual}"
    end

    def assert_gte(actual, expected, msg)
      return if actual >= expected

      raise Error::ResultMismatch, "#{msg}: expected #{expected}, actual #{actual}"
    end

    def assert_matches(actual, expected, msg)
      if actual.nil?
        if expected.is_a?(Hash) && expected.keys == [ '$$unsetOrMatches' ]
          return
        elsif !expected.nil?
          raise Error::ResultMismatch, "#{msg}: expected #{expected} but got nil"
        end
      end

      case expected
      when Array
        raise Error::ResultMismatch, "Expected an array, found #{actual}" unless actual.is_a?(Array)

        unless actual.length == expected.length
          raise Error::ResultMismatch,
                "Expected array of length #{expected.length}, found array of length #{actual.length}: #{actual}"
        end

        expected.each_with_index do |v, i|
          assert_matches(actual[i], v, "#{msg}: index #{i}")
        end
      when Hash
        if expected.keys == %w[$$unsetOrMatches] && expected.values.first.keys == %w[insertedId]
          actual_v = get_actual_value(actual, 'inserted_id')
          expected_v = expected.values.first.values.first
          assert_value_matches(actual_v, expected_v, 'inserted_id')
        elsif expected.keys == %w[insertedId]
          actual_v = get_actual_value(actual, 'inserted_id')
          expected_v = expected.values.first
          assert_value_matches(actual_v, expected_v, 'inserted_id')
        elsif expected.empty?
          # This needs to be a match assertion. Check type only
          # and allow BulkWriteResult and generic operation result.
          unless actual.is_a?(Hash) || actual.is_a?(Mongo::BulkWrite::Result) || actual.is_a?(Mongo::Operation::Result) || actual.is_a?(Mongo::Crypt::RewrapManyDataKeyResult)
            raise Error::ResultMismatch, "#{msg}: expected #{expected}, actual #{actual}"
          end
        else
          expected.each do |k, expected_v|
            if k.start_with?('$$')
              assert_value_matches(actual, expected, k)
            else
              actual_v = get_actual_value(actual, k)
              if expected_v.is_a?(Hash) && expected_v.length == 1 && expected_v.keys.first.start_with?('$$')
                assert_value_matches(actual_v, expected_v, k)
              else
                assert_matches(actual_v, expected_v, "#{msg}: key #{k}")
              end
            end
          end
        end
      else
        # Numbers match by value regardless of BSON integer width. Normalize
        # BSON::Int64/Int32 wrappers to their plain numeric value on both sides
        # so e.g. BSON::Int64(3) and 3 compare equal (the unified format only
        # distinguishes numeric types via $$type assertions).
        actual = actual.value if actual.is_a?(BSON::Int64) || actual.is_a?(BSON::Int32)
        expected = expected.value if expected.is_a?(BSON::Int64) || expected.is_a?(BSON::Int32)
        raise Error::ResultMismatch, "#{msg}: expected #{expected}, actual #{actual}" unless actual == expected
      end
    end

    # The actual value may be of different types depending on the operation.
    # In order to avoid having to write a lot of code to handle the different
    # types, we use this method to get the actual value.
    def get_actual_value(actual, key)
      if actual.is_a?(Hash)
        actual[key]
      elsif actual.is_a?(Mongo::Operation::Result)
        snake_key = Utils.underscore(key)
        if actual.respond_to?(snake_key)
          actual.send(snake_key)
        else
          actual.documents.first[key]
        end
      else
        actual.send(key)
      end
    end

    def assert_type(object, type, msg = nil)
      ok = [ *type ].reduce(false) { |acc, x| acc || type_matches?(object, x) }

      return if ok

      raise Error::ResultMismatch, (msg || '') + ": \"Object '#{object.inspect}' is not of type #{type}\""
    end

    def type_matches?(object, type)
      case type
      when 'object'
        object.is_a?(Hash)
      when 'int', 'long'
        object.is_a?(Integer) || object.is_a?(BSON::Int32) || object.is_a?(BSON::Int64)
      when 'objectId'
        object.is_a?(BSON::ObjectId)
      when 'date'
        object.is_a?(Time)
      when 'double'
        object.is_a?(Float)
      when 'string'
        object.is_a?(String)
      when 'binData'
        object.is_a?(BSON::Binary)
      when 'array'
        object.is_a?(Array)
      else
        raise NotImplementedError, "Unhandled type #{type}"
      end
    end

    def assert_value_matches(actual, expected, msg)
      if expected.is_a?(Hash) && expected.keys.length == 1 &&
         (operator = expected.keys.first).start_with?('$$')
        expected_v = expected.values.first
        case operator
        when '$$unsetOrMatches'
          if actual
            if actual.is_a?(Mongo::BulkWrite::Result) || actual.is_a?(Mongo::Operation::Result)
              assert_result_matches(actual, UsingHash[expected_v])
            else
              assert_matches(actual, expected_v, msg)
            end
          end
        when '$$matchesHexBytes'
          expected_data = decode_hex_bytes(expected_v)
          raise Error::ResultMismatch, 'Hex bytes do not match' unless actual == expected_data
        when '$$exists'
          case expected_v
          when true
            raise Error::ResultMismatch, "#{msg}: wanted value to exist, but it did not" if actual.nil?
          when false
            raise Error::ResultMismatch, "#{msg}: wanted value to not exist, but it did" if actual
          else
            raise NotImplementedError, "Bogus value #{expected_v}"
          end
        when '$$sessionLsid'
          entities.get(:session, expected_v)
          # TODO: - sessions do not expose server sessions after being ended
          # unless actual_v == {'id' => expected_session.server_session.session_id.to_bson}
          #  raise Error::ResultMismatch, "Session does not match: wanted #{expected_session}, have #{actual_v}"
          # end
        when '$$type'
          assert_type(actual, expected_v, msg)
        when '$$matchesEntity'
          result = entities.get(:result, expected_v)
          unless actual == result
            raise Error::ResultMismatch,
                  "Actual value #{actual} does not match entity #{expected_v} with value #{result}"
          end
        when '$$lte'
          actual_num = unwrap_bson_int(actual)
          expected_num = unwrap_bson_int(expected_v)
          if !actual_num.is_a?(Numeric) || !expected_num.is_a?(Numeric) || actual_num > expected_num
            raise Error::ResultMismatch, "Actual value #{actual} should be less than or equal to #{expected_v}"
          end
        when '$$gte'
          actual_num = unwrap_bson_int(actual)
          expected_num = unwrap_bson_int(expected_v)
          if !actual_num.is_a?(Numeric) || !expected_num.is_a?(Numeric) || actual_num < expected_num
            raise Error::ResultMismatch, "Actual value #{actual} should be greater than or equal to #{expected_v}"
          end
        when '$$matchAsDocument'
          actual_v = BSON::ExtJSON.parse(actual)
          match_as_root = false
          if expected_v.keys.first == '$$matchAsRoot'
            expected_v = expected_v.values.first
            match_as_root = true
          end
          assert_document_matches(actual_v, expected_v, msg, as_root: match_as_root)
        else
          raise NotImplementedError, "Unknown operator #{operator}"
        end
      elsif actual != expected
        raise Error::ResultMismatch, "Mismatch for #{msg}: expected #{expected}, have #{actual}"
      end
    end

    def assert_tracing_messages
      return unless @expected_tracing_messages

      @expected_tracing_messages.each do |spec|
        spec = UsingHash[spec]
        client_id = spec.use!('client')
        client = entities.get(:client, client_id)
        tracer = @tracers.fetch(client)
        expected_spans = spec.use!('spans')
        ignore_extra_spans = if (ignore = spec.use('ignoreExtraSpans'))
                               # Ruby treats 0 as truthy, whereas the spec tests use it as falsy.
                               (ignore == 0) ? false : ignore
                             else
                               false
                             end
        actual_spans = tracer.span_hierarchy
        if (!ignore_extra_spans && actual_spans.length != expected_spans.length) ||
           (ignore_extra_spans && actual_spans.length < expected_spans.length)
          raise Error::ResultMismatch,
                "Span count mismatch: expected #{expected_spans.length}, actual #{actual_spans.length}\nExpected: #{expected_spans}\nActual: #{actual_spans}"
        end

        if ignore_extra_spans
          expected_spans.each do |expected|
            actual = actual_spans.find { |s| s.name == expected['name'] }
            raise Error::ResultMismatch, "Could not find span with name #{expected['name']}" if actual.nil?

            assert_span_matches(actual, expected)
          end
        else
          expected_spans.each_with_index do |expected, i|
            assert_span_matches(actual_spans[i], expected)
          end
        end
      end
    end

    def assert_span_matches(actual, expected)
      assert_eq(actual.name, expected.use!('name'), 'Span name does not match')
      expected_attributes = UsingHash[expected.use!('attributes')]
      expected_attributes.each do |key, value|
        actual_value = actual.attributes[key]
        assert_value_matches(actual_value, value, "Span attribute #{key}")
      end

      expected_nested_spans = expected.use('nested') || []
      expected_nested_spans.each_with_index do |nested_expected, i|
        assert_span_matches(actual.nested[i], nested_expected)
      end
    end

    private

    def unwrap_bson_int(value)
      (value.is_a?(BSON::Int64) || value.is_a?(BSON::Int32)) ? value.value : value
    end
  end
end
