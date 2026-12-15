# frozen_string_literal: true

require 'spec_helper'

require 'opentelemetry/sdk'

# Covers driver helpers that are not exercised by the shared YAML fixtures
# in spec/spec_tests/data/open_telemetry/.
describe 'OpenTelemetry operation spans for uncovered helpers' do
  let(:exporter) { OpenTelemetry::SDK::Trace::Export::InMemorySpanExporter.new }
  let(:tracer_provider) do
    OpenTelemetry::SDK::Trace::TracerProvider.new.tap do |provider|
      provider.add_span_processor(
        OpenTelemetry::SDK::Trace::Export::SimpleSpanProcessor.new(exporter)
      )
    end
  end
  let(:otel_tracer) { tracer_provider.tracer('tracing-operations-spec') }

  let(:client) do
    new_local_client(
      SpecConfig.instance.addresses,
      SpecConfig.instance.all_test_options.merge(
        database: SpecConfig.instance.test_db,
        tracing: { enabled: true, tracer: otel_tracer }
      )
    )
  end
  let(:db_name) { SpecConfig.instance.test_db }
  let(:collection_name) { 'tracing_operations_spec' }
  let(:collection) { client[collection_name] }

  before do
    authorized_client[collection_name].drop
    authorized_client[collection_name].insert_many([ { _id: 1, x: 1 }, { _id: 2, x: 2 } ])
    exporter.reset
  end

  after do
    authorized_client[collection_name].drop
  end

  def operation_spans
    exporter.finished_spans.select { |span| span.attributes.key?('db.operation.name') }
  end

  def command_spans
    exporter.finished_spans.select { |span| span.attributes.key?('db.command.name') }
  end

  describe 'Collection#delete_one' do
    it 'reports delete as db.operation.name and nests the delete command span' do
      collection.delete_one(_id: 1)

      expect(operation_spans.map(&:name)).to eq([ "delete #{db_name}.#{collection_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('delete')
      expect(op_span.attributes['db.namespace']).to eq(db_name)
      expect(op_span.attributes['db.collection.name']).to eq(collection_name)
      expect(command_spans.first.parent_span_id).to eq(op_span.span_id)
    end
  end

  describe 'Collection#update_many' do
    it 'reports update as db.operation.name and nests the update command span' do
      collection.update_many({}, { '$inc' => { x: 1 } })

      expect(operation_spans.map(&:name)).to eq([ "update #{db_name}.#{collection_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('update')
      expect(command_spans.first.parent_span_id).to eq(op_span.span_id)
    end
  end

  describe 'Collection#replace_one' do
    it 'reports update as db.operation.name and nests the update command span' do
      collection.replace_one({ _id: 1 }, { x: 10 })

      expect(operation_spans.map(&:name)).to eq([ "update #{db_name}.#{collection_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('update')
      expect(command_spans.first.parent_span_id).to eq(op_span.span_id)
    end
  end

  describe 'Collection#find_one_and_delete' do
    it 'reports findAndModify as db.operation.name and nests the findAndModify command span' do
      collection.find_one_and_delete(_id: 1)

      expect(operation_spans.map(&:name)).to eq([ "findAndModify #{db_name}.#{collection_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('findAndModify')
      expect(command_spans.first.parent_span_id).to eq(op_span.span_id)
    end
  end

  describe 'Collection#find_one_and_replace' do
    it 'reports findAndModify as db.operation.name and nests the findAndModify command span' do
      collection.find_one_and_replace({ _id: 1 }, { x: 20 })

      expect(operation_spans.map(&:name)).to eq([ "findAndModify #{db_name}.#{collection_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('findAndModify')
      expect(command_spans.first.parent_span_id).to eq(op_span.span_id)
    end
  end

  describe 'Index::View#drop_one' do
    before do
      authorized_client[collection_name].indexes.create_one({ x: 1 }, name: 'x_1')
      exporter.reset
    end

    it 'reports dropIndexes as db.operation.name' do
      collection.indexes.drop_one('x_1')

      expect(operation_spans.map(&:name)).to eq([ "dropIndexes #{db_name}.#{collection_name}" ])
      expect(operation_spans.first.attributes['db.operation.name']).to eq('dropIndexes')
    end
  end

  describe 'Database#collection_names' do
    it 'reports listCollections as db.operation.name without db.collection.name' do
      client.database.collection_names

      expect(operation_spans.map(&:name)).to eq([ "listCollections #{db_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('listCollections')
      expect(op_span.attributes).not_to have_key('db.collection.name')
    end
  end

  describe 'Database#drop' do
    let(:drop_db_name) { "#{db_name}_tracing_drop" }

    after do
      authorized_client.use(drop_db_name).database.drop
    end

    it 'reports dropDatabase as db.operation.name without db.collection.name' do
      client.use(drop_db_name).database.drop

      expect(operation_spans.map(&:name)).to eq([ "dropDatabase #{drop_db_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('dropDatabase')
      expect(op_span.attributes).not_to have_key('db.collection.name')
    end
  end

  describe 'Database#aggregate' do
    it 'reports aggregate without db.collection.name' do
      client.database.aggregate([ { '$listLocalSessions' => {} }, { '$limit' => 1 } ]).to_a

      expect(operation_spans.map(&:name)).to eq([ "aggregate #{db_name}" ])
      op_span = operation_spans.first
      expect(op_span.attributes['db.operation.name']).to eq('aggregate')
      expect(op_span.attributes).not_to have_key('db.collection.name')
    end
  end

  describe 'Database#watch' do
    require_topology :replica_set, :sharded, :load_balanced

    it 'reports watch on the database without db.collection.name' do
      stream = client.database.watch
      begin
        expect(operation_spans.map(&:name)).to eq([ "watch #{db_name}" ])
        op_span = operation_spans.first
        expect(op_span.attributes['db.operation.name']).to eq('watch')
        expect(op_span.attributes['db.namespace']).to eq(db_name)
        expect(op_span.attributes).not_to have_key('db.collection.name')
        expect(op_span.attributes['db.mongodb.cursor_id']).to be > 0
      ensure
        stream.close
      end
    end
  end

  describe 'Client#watch' do
    require_topology :replica_set, :sharded, :load_balanced

    it 'reports watch on admin without db.collection.name' do
      stream = client.watch
      begin
        expect(operation_spans.map(&:name)).to eq([ 'watch admin' ])
        op_span = operation_spans.first
        expect(op_span.attributes['db.operation.name']).to eq('watch')
        expect(op_span.attributes['db.namespace']).to eq('admin')
        expect(op_span.attributes).not_to have_key('db.collection.name')
        expect(op_span.attributes['db.mongodb.cursor_id']).to be > 0
      ensure
        stream.close
      end
    end
  end

  describe 'ChangeStream resume' do
    require_topology :replica_set, :sharded

    it 'creates a new watch operation span when resuming' do
      stream = collection.watch([], max_await_time_ms: 50)
      begin
        authorized_client.use(:admin).command(
          configureFailPoint: 'failCommand',
          mode: { times: 1 },
          data: { failCommands: [ 'getMore' ], closeConnection: true }
        )
        authorized_client[collection_name].insert_one(_id: 99, x: 99)
        doc = stream.try_next
        expect(doc['fullDocument']['_id']).to eq(99)

        watch_spans = operation_spans.select { |s| s.attributes['db.operation.name'] == 'watch' }
        expect(watch_spans.length).to eq(2)
      ensure
        authorized_client.use(:admin).command(configureFailPoint: 'failCommand', mode: 'off')
        stream.close
      end
    end
  end

  describe 'Database#read_command' do
    it 'defaults db.operation.name to runCommand' do
      client.database.read_command(ping: 1)

      expect(operation_spans.map(&:name)).to eq([ "runCommand #{db_name}" ])
      expect(operation_spans.first.attributes['db.operation.name']).to eq('runCommand')
    end
  end

  describe 'Collection#insert_many' do
    it 'reports insert as db.operation.name' do
      collection.insert_many([ { _id: 10, x: 10 }, { _id: 11, x: 11 } ])

      expect(operation_spans.map(&:name)).to eq([ "insert #{db_name}.#{collection_name}" ])
      expect(operation_spans.first.attributes['db.operation.name']).to eq('insert')
    end
  end

  describe 'Collection#bulk_write edge cases' do
    it 'maps replace_one with update_one to update' do
      collection.bulk_write(
        [
          { replace_one: { filter: { _id: 1 }, replacement: { x: 100 } } },
          { update_one: { filter: { _id: 2 }, update: { '$set' => { x: 200 } } } }
        ]
      )

      expect(operation_spans.map(&:name)).to eq([ "update #{db_name}.#{collection_name}" ])
      expect(operation_spans.first.attributes['db.operation.name']).to eq('update')
    end

    it 'records BulkWriteError on the operation span' do
      expect do
        collection.bulk_write(
          [
            { insert_one: { _id: 1, x: 1 } },
            { insert_one: { _id: 30, x: 30 } }
          ],
          ordered: false
        )
      end.to raise_error(Mongo::Error::BulkWriteError)

      expect(operation_spans.length).to eq(1)
      op_span = operation_spans.first
      expect(op_span.status.code).to eq(OpenTelemetry::Trace::Status::ERROR)
      expect(op_span.events.map(&:name)).to include('exception')
    end

    context 'within a transaction' do
      require_topology :replica_set, :sharded, :load_balanced

      it 'nests the bulk_write operation span under the transaction span' do
        client.start_session do |session|
          session.with_transaction do
            collection.bulk_write(
              [
                { insert_one: { _id: 40, x: 40 } },
                { update_one: { filter: { _id: 1 }, update: { '$set' => { x: 41 } } } }
              ],
              session: session
            )
          end
        end

        txn_span = exporter.finished_spans.find { |s| s.name == 'transaction' }
        bw_span = operation_spans.find { |s| s.attributes['db.operation.name'] == 'bulkWrite' }
        expect(bw_span).not_to be_nil
        expect(bw_span.parent_span_id).to eq(txn_span.span_id)
      end
    end
  end
end
