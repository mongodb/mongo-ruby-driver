# frozen_string_literal: true

require 'lite_spec_helper'

describe Mongo::URI::SRVProtocol do
  describe 'custom SRV host validation' do
    let(:validator) { ->(_host) { true } }
    let(:srv_result) do
      result = Mongo::Srv::Result.new('blogs.example.com', srv_host_validator: validator)
      record = double('record', target: 'cluster!.evil.com', port: 27_017, ttl: 1)
      result.add_record(record)
      result
    end

    before do
      resolver = instance_double(Mongo::Srv::Resolver)
      allow(Mongo::Srv::Resolver).to receive(:new).and_return(resolver)
      allow(resolver).to receive(:get_txt_options_string)
      expect(resolver).to receive(:get_records).with(
        'blogs.example.com',
        nil,
        nil,
        srv_allowed_hosts_suffix: nil,
        srv_host_validator: validator
      ).and_return(srv_result)
    end

    it 'does not apply the default hostname label requirement after callback approval' do
      uri = Mongo::URI.get('mongodb+srv://blogs.example.com', srv_host_validator: validator)

      expect(uri.servers).to eq([ 'cluster!.evil.com:27017' ])
      expect(Mongo::Address.new(uri.servers.first).host).to eq('cluster!.evil.com')
    end
  end

  describe 'configured suffix precedence' do
    let(:client_suffix) { '.client.example.net' }
    let(:srv_result) do
      result = Mongo::Srv::Result.new('cluster.example.com', srv_allowed_hosts_suffix: client_suffix)
      record = double('record', target: 'db.client.example.net', port: 27_017, ttl: 1)
      result.add_record(record)
      result
    end

    before do
      resolver = instance_double(Mongo::Srv::Resolver)
      allow(Mongo::Srv::Resolver).to receive(:new).and_return(resolver)
      allow(resolver).to receive(:get_txt_options_string)
      expect(resolver).to receive(:get_records).with(
        'cluster.example.com',
        nil,
        nil,
        srv_allowed_hosts_suffix: client_suffix,
        srv_host_validator: nil
      ).and_return(srv_result)
    end

    it 'allows a Ruby Client option to override the URI option during initial resolution' do
      uri = Mongo::URI.get(
        'mongodb+srv://cluster.example.com/?srvAllowedHostsSuffix=.uri.example.com',
        srv_allowed_hosts_suffix: client_suffix
      )

      expect(uri.servers).to eq([ 'db.client.example.net:27017' ])
    end
  end
end
