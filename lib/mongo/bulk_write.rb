# frozen_string_literal: true

# Copyright (C) 2014-2020 MongoDB Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

require 'mongo/bulk_write/result'
require 'mongo/bulk_write/transformable'
require 'mongo/bulk_write/validatable'
require 'mongo/bulk_write/combineable'
require 'mongo/bulk_write/ordered_combiner'
require 'mongo/bulk_write/unordered_combiner'
require 'mongo/bulk_write/result_combiner'

module Mongo
  class BulkWrite
    extend Forwardable
    include Operation::ResponseHandling

    # @return [ Mongo::Collection ] collection The collection.
    attr_reader :collection

    # @return [ Array<Hash, BSON::Document> ] requests The requests.
    attr_reader :requests

    # @return [ Hash, BSON::Document ] options The options.
    attr_reader :options

    # Delegate various methods to the collection.
    def_delegators :@collection,
                   :database,
                   :cluster,
                   :write_with_retry,
                   :nro_write_with_retry,
                   :next_primary,
                   :tracer

    def_delegators :database, :client

    # BulkWrite implements the db_name, coll_name, and cursor_id readers
    # expected by OperationTracer so it can be traced directly without
    # allocating a wrapper operation object.

    # @return [ String ] The database name for operation tracing.
    #
    # @api private
    def db_name
      database.name
    end

    # @return [ String ] The collection name for operation tracing.
    #
    # @api private
    def coll_name
      collection.name
    end

    # @return [ nil ] Bulk writes do not operate on a cursor.
    #
    # @api private
    def cursor_id
      nil
    end

    # Execute the bulk write operation.
    #
    # @example Execute the bulk write.
    #   bulk_write.execute
    #
    # @return [ Mongo::BulkWrite::Result ] The result.
    #
    # @since 2.1.0
    def execute
      operation_id = Monitoring.next_operation_id
      result_combiner = ResultCombiner.new
      operations = op_combiner.combine
      validate_requests!
      deadline = calculate_deadline

      client.with_session(@options) do |session|
        with_tracing(session, deadline, operations) do
          operations.each do |operation|
            context = Operation::Context.new(
              client: client,
              session: session,
              operation_timeouts: operation_timeouts(deadline)
            )
            if single_statement?(operation)
              write_concern = write_concern(session)
              write_with_retry(write_concern, context: context) do |connection, txn_num, context|
                execute_operation(
                  operation.keys.first,
                  operation.values.flatten,
                  connection,
                  context,
                  operation_id,
                  result_combiner,
                  session,
                  txn_num
                )
              end
            else
              nro_write_with_retry(write_concern, context: context) do |connection, _txn_num, context|
                execute_operation(
                  operation.keys.first,
                  operation.values.flatten,
                  connection,
                  context,
                  operation_id,
                  result_combiner,
                  session
                )
              end
            end
          end
          result_combiner.result
        end
      end
    end

    # Create the new bulk write operation.
    #
    # @api private
    #
    # @example Create an ordered bulk write.
    #   Mongo::BulkWrite.new(collection, [{ insert_one: { _id: 1 }}])
    #
    # @example Create an unordered bulk write.
    #   Mongo::BulkWrite.new(collection, [{ insert_one: { _id: 1 }}], ordered: false)
    #
    # @example Create an ordered mixed bulk write.
    #   Mongo::BulkWrite.new(
    #     collection,
    #     [
    #       { insert_one: { _id: 1 }},
    #       { update_one: { filter: { _id: 0 }, update: { '$set' => { name: 'test' }}}},
    #       { delete_one: { filter: { _id: 2 }}}
    #     ]
    #   )
    #
    # @param [ Mongo::Collection ] collection The collection.
    # @param [ Enumerable<Hash, BSON::Document> ] requests The requests,
    #   cannot be empty.
    # @param [ Hash, BSON::Document ] options The options.
    #
    # @since 2.1.0
    def initialize(collection, requests, options = {})
      @collection = collection
      @requests = requests
      @options = options || {}
      return unless @options[:timeout_ms] && @options[:timeout_ms] < 0

      raise ArgumentError, 'timeout_ms options must be non-negative integer'
    end

    # Is the bulk write ordered?
    #
    # @api private
    #
    # @example Is the bulk write ordered?
    #   bulk_write.ordered?
    #
    # @return [ true, false ] If the bulk write is ordered.
    #
    # @since 2.1.0
    def ordered?
      @ordered ||= options.fetch(:ordered, true)
    end

    # Get the write concern for the bulk write.
    #
    # @api private
    #
    # @example Get the write concern.
    #   bulk_write.write_concern
    #
    # @return [ WriteConcern ] The write concern.
    #
    # @since 2.1.0
    def write_concern(session = nil)
      @write_concern ||= if options[:write_concern]
                           WriteConcern.get(options[:write_concern])
                         else
                           collection.write_concern_with_session(session)
                         end
    end

    private

    SINGLE_STATEMENT_OPS = %i[delete_one
                              update_one
                              insert_one].freeze

    TRACING_OP_MAP = {
      insert_one: 'insert',
      update_one: 'update',
      update_many: 'update',
      replace_one: 'update',
      delete_one: 'delete',
      delete_many: 'delete',
    }.freeze
    private_constant :TRACING_OP_MAP

    # Runs the block inside an operation span when tracing is enabled,
    # avoiding context and name derivation overhead when tracing is off.
    def with_tracing(session, deadline, operations, &block)
      return yield unless tracer.enabled?

      span_context = Operation::Context.new(
        client: client,
        session: session,
        operation_timeouts: operation_timeouts(deadline)
      )
      tracer.trace_operation(self, span_context, op_name: tracing_operation_name(operations), &block)
    end

    # Derives the OpenTelemetry db.operation.name for the bulk write: the
    # single write type's name when every model maps to the same write type,
    # or 'bulkWrite' when the models are mixed.
    #
    # @param [ Array<Hash> ] operations Combined operation groups keyed by Symbol.
    #
    # @return [ String ] The derived operation name.
    def tracing_operation_name(operations)
      derived = nil
      operations.each do |operation|
        # Combined groups are keyed by Symbol, so read the Symbol key directly
        # rather than converting to String via OpenTelemetry.first_key.
        key = operation.each_key { |k| break k } # rubocop:disable Lint/UnreachableLoop -- first key only
        type = TRACING_OP_MAP[key] || 'bulkWrite'
        if derived.nil?
          derived = type
        elsif derived != type
          return 'bulkWrite'
        end
      end
      derived || 'bulkWrite'
    end

    # @return [ Float | nil ] Deadline for the batch of operations, if set.
    def calculate_deadline
      timeout_ms = @options[:timeout_ms] || collection.timeout_ms
      return nil if timeout_ms.nil?

      if timeout_ms == 0
        0
      else
        Utils.monotonic_time + (timeout_ms / 1_000.0)
      end
    end

    # Returns the operation_timeouts hash for creating an Operation::Context.
    # Uses operation_timeout_ms when the timeout was explicitly set on the
    # bulk write, or inherited_timeout_ms when it comes from the collection
    # or client. This distinction is important inside transactions where
    # operation_timeout_ms is not allowed (RUBY-3685).
    def operation_timeouts(deadline)
      timeout = op_timeout_ms(deadline)
      return {} if timeout.nil?

      if @options[:timeout_ms]
        { operation_timeout_ms: timeout }
      else
        { inherited_timeout_ms: timeout }
      end
    end

    # @param [ Float | nil ] deadline Deadline for the batch of operations.
    #
    # @return [ Integer | nil ] Timeout in milliseconds for the next operation.
    def op_timeout_ms(deadline)
      return nil if deadline.nil?

      if deadline == 0
        0
      else
        ((deadline - Utils.monotonic_time) * 1_000).to_i
      end
    end

    def single_statement?(operation)
      SINGLE_STATEMENT_OPS.include?(operation.keys.first)
    end

    def base_spec(operation_id, session)
      {
        db_name: database.name,
        coll_name: collection.name,
        write_concern: write_concern(session),
        ordered: ordered?,
        operation_id: operation_id,
        bypass_document_validation: !!options[:bypass_document_validation],
        max_time_ms: options[:max_time_ms],
        options: options,
        id_generator: client.options[:id_generator],
        session: session,
        comment: options[:comment],
        let: options[:let],
      }
    end

    def execute_operation(name, values, connection, context, operation_id, result_combiner, session, txn_num = nil)
      unpin_maybe(session, connection) do
        if values.size > connection.description.max_write_batch_size
          split_execute(name, values, connection, context, operation_id, result_combiner, session, txn_num)
        else
          result = send(name, values, connection, context, operation_id, session, txn_num)

          add_server_diagnostics(connection) do
            add_error_labels(connection, context) do
              result_combiner.combine!(result, values.size)
            end
          end
        end
      end
    # The size of each section in the message
    # is independently capped at 16m and each bulk operation becomes
    # its own section. The size of the entire bulk write is limited to 48m.
    rescue Error::MaxBSONSize, Error::MaxMessageSize => e
      raise e if values.size <= 1

      unpin_maybe(session, connection) do
        split_execute(name, values, connection, context, operation_id, result_combiner, session, txn_num)
      end
    end

    def op_combiner
      @op_combiner ||= ordered? ? OrderedCombiner.new(requests) : UnorderedCombiner.new(requests)
    end

    def split_execute(name, values, connection, context, operation_id, result_combiner, session, txn_num)
      execute_operation(name, values.shift(values.size / 2), connection, context, operation_id, result_combiner,
                        session, txn_num)

      txn_num = session.next_txn_num if txn_num && !session.in_transaction?
      execute_operation(name, values, connection, context, operation_id, result_combiner, session, txn_num)
    end

    def delete_one(documents, connection, context, operation_id, session, txn_num)
      QueryCache.clear_namespace(collection.namespace)

      spec = base_spec(operation_id, session).merge(deletes: documents, txn_num: txn_num)
      Operation::Delete.new(spec).bulk_execute(connection, context: context)
    end

    def delete_many(documents, connection, context, operation_id, session, _txn_num)
      QueryCache.clear_namespace(collection.namespace)

      spec = base_spec(operation_id, session).merge(deletes: documents)
      Operation::Delete.new(spec).bulk_execute(connection, context: context)
    end

    def insert_one(documents, connection, context, operation_id, session, txn_num)
      QueryCache.clear_namespace(collection.namespace)

      spec = base_spec(operation_id, session).merge(documents: documents, txn_num: txn_num)
      Operation::Insert.new(spec).bulk_execute(connection, context: context)
    end

    def update_one(documents, connection, context, operation_id, session, txn_num)
      QueryCache.clear_namespace(collection.namespace)

      spec = base_spec(operation_id, session).merge(updates: documents, txn_num: txn_num)
      Operation::Update.new(spec).bulk_execute(connection, context: context)
    end
    alias replace_one update_one

    def update_many(documents, connection, context, operation_id, session, _txn_num)
      QueryCache.clear_namespace(collection.namespace)

      spec = base_spec(operation_id, session).merge(updates: documents)
      Operation::Update.new(spec).bulk_execute(connection, context: context)
    end

    # Perform the request document validation required by driver specifications.
    # This method validates the first key of each update request document to be
    # an operator (i.e. start with $) and the first key of each replacement
    # document to not be an operator (i.e. not start with $). The request document
    # may be invalid without this method flagging it as such (for example an
    # update or replacement document containing some keys which are operators
    # and some which are not), in which case the driver expects the server to
    # fail the operation with an error.
    #
    # Raise an ArgumentError if requests is empty.
    #
    # @raise [ Error::InvalidUpdateDocument, Error::InvalidReplacementDocument,
    #   ArgumentError ]
    #   if the document is invalid.
    def validate_requests!
      requests_empty = true
      @requests.each do |req|
        requests_empty = false
        if (op = req.keys.first)
          if %i[update_one update_many].include?(op)
            if (doc = maybe_first(req.dig(op, :update))) && (key = doc.keys&.first) && !key.to_s.start_with?('$')
              raise Error::InvalidUpdateDocument.new(key: key) if Mongo.validate_update_replace

              Error::InvalidUpdateDocument.warn(Logger.logger, key)

            end
          elsif op == :replace_one
            if (key = req.dig(op, :replacement)&.keys&.first) && key.to_s.start_with?('$')
              raise Error::InvalidReplacementDocument.new(key: key) if Mongo.validate_update_replace

              Error::InvalidReplacementDocument.warn(Logger.logger, key)

            end
          end
        end
      end.tap do
        raise ArgumentError, 'Bulk write requests cannot be empty' if requests_empty
      end
    end

    # If the given object is an array return the first element, otherwise
    # return the given object.
    #
    # @param [ Object ] obj The given object.
    #
    # @return [ Object ] The first element of the array or the given object.
    def maybe_first(obj)
      obj.is_a?(Array) ? obj.first : obj
    end
  end
end
