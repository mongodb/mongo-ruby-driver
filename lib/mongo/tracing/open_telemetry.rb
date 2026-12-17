# frozen_string_literal: true

# Copyright (C) 2025-present MongoDB Inc.
#
# Licensed under the Apache License, Version 2.0 (the 'License');
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an 'AS IS' BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

require 'set'

module Mongo
  module Tracing
    # This module contains OpenTelemetry tracing functionality for MongoDB operations.
    module OpenTelemetry
      # Commands whose command value is never a collection name (for example,
      # a username, role name, or literal 1).
      #
      # @api private
      NOT_COLLECTION_COMMANDS = Set.new(
        %w[
          abortTransaction
          commitTransaction
          createRole
          createUser
          dropAllRolesFromDatabase
          dropAllUsersFromDatabase
          dropRole
          dropUser
          grantPrivilegesToRole
          grantPrivilegesToUser
          grantRolesToRole
          grantRolesToUser
          invalidateUserCache
          listCollections
          listDatabases
          revokePrivilegesFromRole
          revokePrivilegesFromUser
          revokeRolesFromRole
          revokeRolesFromUser
          rolesInfo
          updateRole
          updateUser
          usersInfo
        ]
      ).freeze

      extend self

      # Returns +value+ as a String if it names a user collection, or nil
      # when it is empty, not a String/Symbol, or a +$cmd+ pseudo-collection.
      #
      # @param value [ Object ] candidate collection name.
      #
      # @return [ String | nil ] the collection name, or nil.
      #
      # @api private
      def valid_collection_name(value)
        return nil unless value.is_a?(String) || value.is_a?(Symbol)

        name = value.to_s
        return nil if name.empty? || name.start_with?(Database::COMMAND)

        name
      end

      # Extracts the target collection name from a command document, or nil
      # when the command does not target a specific collection or runs against
      # the +admin+ database.
      #
      # @param command_name [ String ] the command name.
      # @param db_name [ String ] the database name.
      # @param doc [ Hash ] the command document.
      #
      # @return [ String | nil ] the collection name, or nil.
      #
      # @api private
      def extract_command_collection(command_name, db_name, doc)
        return nil if db_name == Database::ADMIN
        return nil if NOT_COLLECTION_COMMANDS.include?(command_name)

        case command_name
        when 'explain'
          inner = doc['explain'] || doc[:explain]
          return nil unless inner.is_a?(Hash)

          inner_name = first_key(inner)
          inner_name ? extract_command_collection(inner_name, db_name, inner) : nil
        when 'getMore'
          valid_collection_name(doc['collection'] || doc[:collection])
        else
          valid_collection_name(first_value(doc))
        end
      end

      # Returns the first key of +doc+ as a String without allocating a keys array.
      #
      # @param doc [ Hash ] the document.
      #
      # @return [ String | nil ] the first key as a String, or nil if empty.
      #
      # @api private
      def first_key(doc)
        doc.each_key { |key| return key.to_s } # rubocop:disable Lint/UnreachableLoop -- first key only
        nil
      end

      # Returns the first value of +doc+ without allocating a values array.
      #
      # @param doc [ Hash ] the document.
      #
      # @return [ Object ] the first value, or nil if empty.
      #
      # @api private
      def first_value(doc)
        doc.each_value { |val| return val } # rubocop:disable Lint/UnreachableLoop -- first value only
        nil
      end
    end
  end
end

require 'mongo/tracing/open_telemetry/command_tracer'
require 'mongo/tracing/open_telemetry/operation_tracer'
require 'mongo/tracing/open_telemetry/tracer'
