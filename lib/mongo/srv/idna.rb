# frozen_string_literal: true

# Copyright (C) 2026 MongoDB Inc.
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

module Mongo
  module Srv
    # Minimal IDNA label conversion used to normalize SRV names to A-labels.
    #
    # This implements the Punycode encoding and decoding algorithm from RFC 3492
    # and a conservative profile for non-ASCII labels. It does not enforce ASCII
    # hostname syntax; SRV validation applies the appropriate label rules after
    # normalization.
    #
    # @api private
    module IDNA
      # @return [ Integer ] The Punycode base (RFC 3492, section 5).
      BASE = 36

      # @return [ Integer ] The minimum threshold (RFC 3492, section 5).
      TMIN = 1

      # @return [ Integer ] The maximum threshold (RFC 3492, section 5).
      TMAX = 26

      # @return [ Integer ] The skew parameter (RFC 3492, section 5).
      SKEW = 38

      # @return [ Integer ] The damp parameter (RFC 3492, section 5).
      DAMP = 700

      # @return [ Integer ] The initial bias (RFC 3492, section 5).
      INITIAL_BIAS = 72

      # @return [ Integer ] The initial code point (RFC 3492, section 5).
      INITIAL_N = 128

      # @return [ Integer ] The maximum Unicode code point.
      MAX_CODEPOINT = 0x10ffff

      # @return [ Regexp ] Unicode script properties used to identify RTL characters.
      RTL_SCRIPTS = Regexp.union(
        /\p{Arabic}/u,
        /\p{Hebrew}/u,
        /\p{Syriac}/u,
        /\p{Thaana}/u,
        /\p{Nko}/u,
        /\p{Samaritan}/u,
        /\p{Mandaic}/u,
        /\p{Cypriot}/u,
        /\p{Lydian}/u,
        /\p{Meroitic_Hieroglyphs}/u,
        /\p{Meroitic_Cursive}/u,
        /\p{Kharoshthi}/u,
        /\p{Manichaean}/u,
        /\p{Avestan}/u,
        /\p{Inscriptional_Parthian}/u,
        /\p{Inscriptional_Pahlavi}/u,
        /\p{Psalter_Pahlavi}/u,
        /\p{Old_Turkic}/u,
        /\p{Adlam}/u,
        /\p{Hanifi_Rohingya}/u,
        /\p{Old_Hungarian}/u,
        /\p{Imperial_Aramaic}/u,
        /\p{Phoenician}/u,
        /\p{Ugaritic}/u,
        /\p{Mende_Kikakui}/u,
        /\p{Old_South_Arabian}/u,
        /\p{Old_North_Arabian}/u,
        /\p{Nabataean}/u,
        /\p{Palmyrene}/u,
        /\p{Hatran}/u
      )

      # @return [ Regexp ] Decimal digits permitted by the supported bidi profile.
      BIDI_DIGITS = /\A[0-9\u0660-\u0669\u06f0-\u06f9]\z/u

      # Potential RTL blocks from Unicode bidi data. These ranges supplement
      # Ruby's Unicode script properties; the label profile still rejects
      # codepoints unassigned by the current runtime's Unicode tables.
      #
      # @return [ Array<Range> ] Code point ranges treated as right-to-left scripts.
      RTL_CODEPOINT_RANGES = [
        0x0590..0x08ff, # Hebrew, Arabic, and adjoining RTL blocks.
        0xfb1d..0xfeff, # Hebrew and Arabic presentation forms.
        0x10800..0x10cff, # Historic RTL scripts.
        0x10d00..0x10eff, # Supplementary RTL scripts and numerals.
        0x10f00..0x10fff, # Sogdian and related historic scripts.
        0x1e800..0x1e8df, # Mende Kikakui.
        0x1e900..0x1e95f, # Adlam.
        0x1ee00..0x1eeff, # Arabic mathematical alphabetic symbols.
      ].freeze

      extend self

      # Converts a Unicode domain name to its ASCII representation.
      #
      # Unicode dot separators are mapped to periods, and each label is
      # normalized and converted to an A-label when necessary.
      #
      # @param [ String ] domain The domain name to convert.
      # @return [ String ] The normalized ASCII domain name.
      # @raise [ ArgumentError ] If the domain contains an invalid IDNA label.
      def to_ascii(domain)
        utf8 = domain.encode(Encoding::UTF_8).tr("\u3002\uFF0E\uFF61", '...')
        utf8.split('.', -1).map { |label| to_ascii_label(label) }.join('.')
      rescue EncodingError, ArgumentError, RangeError => e
        raise ArgumentError, 'Invalid IDNA hostname', cause: e
      end

      # Converts one normalized Unicode label to an ASCII label.
      #
      # @param [ String ] label The label to convert.
      # @return [ String ] The normalized ASCII label or its A-label.
      # @raise [ ArgumentError ] If the label contains disallowed characters.
      def to_ascii_label(label)
        return '' if label.empty?

        normalized = normalize_unicode_label(label)
        return normalize_ascii_label(normalized.tr('A-Z', 'a-z')) if normalized.ascii_only?

        "xn--#{encode(normalized.codepoints)}"
      end

      # Applies NFKC normalization and lowercase to a label. Non-ASCII labels
      # are checked against the supported IDNA profile; ASCII syntax is left to
      # the caller because it depends on the configured SRV validation mode.
      #
      # @param [ String ] label The Unicode label to normalize.
      # @return [ String ] The normalized label.
      # @raise [ ArgumentError ] If a non-ASCII label violates the supported IDNA profile.
      def normalize_unicode_label(label)
        # Lowercasing can decompose characters, so normalize the result again.
        normalized = label.unicode_normalize(:nfkc).downcase.unicode_normalize(:nfkc)
        return normalized if normalized.ascii_only?

        # Use a conservative IDNA profile for non-ASCII labels. Unicode
        # properties follow the Ruby runtime's Unicode version, so codepoints
        # unassigned by that runtime are rejected. ASCII labels are checked
        # separately because srvAllowedHostsSuffix has no extra syntax
        # validation and srvHostValidator may replace host label validation.
        valid = /\A[\p{L}\p{M}\p{N}-]+\z/u.match?(normalized)
        starts_with_mark = /\A\p{M}/u.match?(normalized)
        codepoints = normalized.codepoints
        invalid_hyphen_positions = normalized.start_with?('-') || normalized.end_with?('-')
        # IDNA reserves hyphens in the third and fourth positions for A-labels.
        invalid_hyphen_positions ||= codepoints[2, 2] == [ 0x2d, 0x2d ]
        unless valid && !starts_with_mark && !invalid_hyphen_positions
          raise ArgumentError, 'Disallowed IDNA codepoint or hyphen position'
        end

        validate_bidi_label!(normalized)

        normalized
      end

      # Validates the supported bidirectional rules for an RTL label.
      #
      # @param [ String ] label The normalized label to validate.
      # @return [ nil ]
      # @raise [ ArgumentError ] If the label violates the bidi profile.
      def validate_bidi_label!(label)
        characters = label.chars
        return unless characters.any? { |character| rtl_script_character?(character) }

        validate_rtl_label_characters!(characters)
        validate_rtl_label_ending!(characters)
        validate_bidi_digit_sets!(characters)
      end

      # Checks the initial character and allowed character set for an RTL label.
      #
      # @param [ Array<String> ] characters The characters in the label.
      # @return [ nil ]
      # @raise [ ArgumentError ] If a character is disallowed or the label starts incorrectly.
      def validate_rtl_label_characters!(characters)
        unless rtl_letter?(characters.first)
          raise ArgumentError, 'Invalid IDNA bidirectional label'
        end

        allowed = characters.all? do |character|
          rtl_letter?(character) || /\A\p{M}\z/u.match?(character) || character == '-' ||
            BIDI_DIGITS.match?(character)
        end
        raise ArgumentError, 'Invalid IDNA bidirectional label' unless allowed
      end

      # Checks that the final non-mark character is valid for an RTL label.
      #
      # @param [ Array<String> ] characters The characters in the label.
      # @return [ nil ]
      # @raise [ ArgumentError ] If the label has an invalid ending.
      def validate_rtl_label_ending!(characters)
        last_non_mark = characters.reverse.find { |character| !/\A\p{M}\z/u.match?(character) }
        return if rtl_letter?(last_non_mark) || BIDI_DIGITS.match?(last_non_mark)

        raise ArgumentError, 'Invalid IDNA bidirectional label'
      end

      # Rejects labels that mix Arabic-Indic and European digit sets.
      #
      # @param [ Array<String> ] characters The characters in the label.
      # @return [ nil ]
      # @raise [ ArgumentError ] If both digit sets are present.
      def validate_bidi_digit_sets!(characters)
        has_arabic_indic = characters.any? { |character| character.ord.between?(0x0660, 0x0669) }
        has_european = characters.any? do |character|
          BIDI_DIGITS.match?(character) && !character.ord.between?(0x0660, 0x0669)
        end
        raise ArgumentError, 'Invalid IDNA bidirectional label' if has_arabic_indic && has_european
      end

      # Checks whether a character is a letter in a supported RTL script.
      #
      # @param [ String, nil ] character The character to check.
      # @return [ Boolean | nil ] Whether the character is an RTL letter.
      def rtl_letter?(character)
        character && rtl_script_character?(character) && /\A\p{L}\z/u.match?(character)
      end

      # Checks whether a character belongs to a supported RTL script.
      #
      # @param [ String ] character The character to check.
      # @return [ Boolean ] Whether the character is in an RTL script.
      def rtl_script_character?(character)
        RTL_SCRIPTS.match?(character) || RTL_CODEPOINT_RANGES.any? { |range| range.cover?(character.ord) }
      end

      # Validates and canonicalizes an ASCII label, decoding A-labels as needed.
      #
      # @param [ String ] label The ASCII label to normalize.
      # @return [ String ] The normalized label.
      # @raise [ ArgumentError ] If an A-label is invalid or noncanonical.
      def normalize_ascii_label(label)
        return label unless label.start_with?('xn--')

        decoded = decode(label.delete_prefix('xn--'))
        raise ArgumentError, 'Invalid A-label' unless decoded.any? { |codepoint| codepoint >= 0x80 }

        normalized = normalize_unicode_label(decoded.pack('U*'))
        raise ArgumentError, 'Invalid A-label' if normalized.ascii_only?

        canonical = "xn--#{encode(normalized.codepoints)}"
        raise ArgumentError, 'Invalid A-label' unless canonical == label

        canonical
      end

      # Encodes Unicode code points using the Punycode algorithm in RFC 3492.
      #
      # @param [ Array<Integer> ] input The code points to encode.
      # @return [ String ] The encoded Punycode string.
      # @raise [ ArgumentError ] If a code point is invalid.
      def encode(input)
        validate_codepoints!(input)

        # Copy basic ASCII code points first; RFC 3492 calls their count b.
        output = +''
        basic_count = 0
        input.each do |codepoint|
          next unless codepoint < 0x80

          output << codepoint.chr(Encoding::US_ASCII)
          basic_count += 1
        end

        handled = basic_count
        output << '-' if basic_count.positive? && handled < input.length
        n = INITIAL_N
        delta = 0
        bias = INITIAL_BIAS

        # Encode non-basic code points in ascending order, tracking RFC 3492's n, delta, and bias.
        while handled < input.length
          next_codepoint = input.select { |codepoint| codepoint >= n }.min
          raise ArgumentError, 'Invalid Punycode input' unless next_codepoint

          delta += (next_codepoint - n) * (handled + 1)
          n = next_codepoint

          # Encode each occurrence as a generalized variable-length integer.
          input.each do |codepoint|
            if codepoint < n
              delta += 1
            elsif codepoint == n
              q = delta
              k = BASE
              loop do
                threshold = threshold(k, bias)
                break if q < threshold

                output << encode_digit(threshold + ((q - threshold) % (BASE - threshold)))
                q = (q - threshold) / (BASE - threshold)
                k += BASE
              end
              output << encode_digit(q)
              bias = adapt(delta, handled + 1, handled == basic_count)
              delta = 0
              handled += 1
            end
          end

          delta += 1
          n += 1
        end

        output
      end

      # Decodes a Punycode string using the algorithm in RFC 3492.
      #
      # @param [ String ] input The Punycode string to decode.
      # @return [ Array<Integer> ] The decoded Unicode code points.
      # @raise [ ArgumentError ] If the input is invalid or truncated.
      def decode(input)
        raise ArgumentError, 'Empty Punycode label' if input.empty?

        output = []
        delimiter = input.rindex('-')
        index = 0
        if delimiter
          # The basic prefix before the delimiter is copied unchanged.
          input[0...delimiter].each_byte do |byte|
            raise ArgumentError, 'Invalid Punycode basic codepoint' unless byte < 0x80

            output << byte
          end
          index = delimiter + 1
        end

        n = INITIAL_N
        i = 0
        bias = INITIAL_BIAS

        # Decode one generalized variable-length integer per non-basic code point.
        while index < input.length
          old_i = i
          weight = 1
          k = BASE
          loop do
            raise ArgumentError, 'Truncated Punycode label' if index >= input.length

            digit = decode_digit(input.getbyte(index))
            index += 1
            i += digit * weight
            threshold = threshold(k, bias)
            break if digit < threshold

            weight *= BASE - threshold
            k += BASE
          end

          # Adapt the bias, derive the next code point, and insert it at its decoded index.
          output_length = output.length + 1
          bias = adapt(i - old_i, output_length, old_i.zero?)
          n += i / output_length
          i %= output_length
          validate_codepoints!([ n ])
          output.insert(i, n)
          i += 1
        end

        output
      end

      # Converts a Punycode digit value to its ASCII character.
      #
      # @param [ Integer ] digit The digit value, from 0 through 35.
      # @return [ String ] The encoded digit.
      # @raise [ ArgumentError ] If the value is outside the Punycode base.
      def encode_digit(digit)
        raise ArgumentError, 'Invalid Punycode digit' unless digit.between?(0, BASE - 1)

        value = if digit < 26
                  digit + 97
                else
                  digit - 26 + 48
                end
        value.chr(Encoding::US_ASCII)
      end

      # Converts an ASCII Punycode digit to its numeric value.
      #
      # @param [ Integer ] byte The ASCII byte to decode.
      # @return [ Integer ] The digit value, from 0 through 35.
      # @raise [ ArgumentError ] If the byte is not a Punycode digit.
      def decode_digit(byte)
        case byte
        when 48..57 then byte - 22
        when 65..90 then byte - 65
        when 97..122 then byte - 97
        else raise ArgumentError, 'Invalid Punycode digit'
        end
      end

      # Calculates the current threshold used by the Punycode algorithm.
      #
      # @param [ Integer ] k The current Punycode iteration value.
      # @param [ Integer ] bias The current bias.
      # @return [ Integer ] The threshold for this iteration.
      def threshold(k, bias)
        return TMIN if k <= bias + TMIN
        return TMAX if k >= bias + TMAX

        k - bias
      end

      # Adapts the bias after encoding or decoding a code point.
      #
      # @param [ Integer ] delta The accumulated delta.
      # @param [ Integer ] num_points The number of code points handled.
      # @param [ Boolean ] first_time Whether this is the first adaptation.
      # @return [ Integer ] The adapted bias.
      def adapt(delta, num_points, first_time)
        delta = first_time ? delta / DAMP : delta / 2
        delta += delta / num_points
        k = 0
        while delta > ((BASE - TMIN) * TMAX) / 2
          delta /= BASE - TMIN
          k += BASE
        end
        k + (((BASE - TMIN + 1) * delta) / (delta + SKEW))
      end

      # Rejects values that are not valid Unicode scalar values.
      #
      # @param [ Array<Integer> ] codepoints The code points to validate.
      # @return [ nil ]
      # @raise [ ArgumentError ] If a value is outside Unicode or is a surrogate.
      def validate_codepoints!(codepoints)
        invalid = codepoints.any? do |codepoint|
          codepoint.negative? || codepoint > MAX_CODEPOINT || codepoint.between?(0xd800, 0xdfff)
        end
        raise ArgumentError, 'Invalid Unicode codepoint' if invalid
      end
    end
  end
end
