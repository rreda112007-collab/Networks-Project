import unittest

from protocols import (
    CUSTOM_PROTOCOL,
    JSON_PROTOCOL,
    SUPPORTED_PROTOCOLS,
    Message,
    ProtocolError,
    decode,
    encode,
)


SPECIAL_TEXT = (
    'عربي; quotes: "double"; braces: {}; pipe: |; backslash: \\; '
    'real newline:\nsecond line; literal slash-n: \\n; '
    'real tab:\tend; literal slash-t: \\t.'
)


class ProtocolTests(unittest.TestCase):
    def test_messages_round_trip_in_both_protocols(self):
        messages = (
            Message(
                type="message",
                sender="Alice",
                recipient="Bob",
                text=SPECIAL_TEXT,
            ),
            Message(
                type="ack",
                sender="Bob",
                ack_for="message-123",
            ),
            Message(
                type="sync_request",
                sender="Alice",
                after_id="message-123",
            ),
            Message(
                type="error",
                sender="server",
                text="Example error",
            ),
        )

        for protocol in SUPPORTED_PROTOCOLS:
            for message in messages:
                with self.subTest(protocol=protocol, message_type=message.type):
                    encoded = encode(message, protocol)
                    decoded = decode(encoded, protocol)
                    self.assertEqual(decoded, message)

    def test_duplicate_json_field_is_rejected(self):
        bad_json = '{"type":"message","type":"ack"}'

        with self.assertRaises(ProtocolError):
            decode(bad_json, JSON_PROTOCOL)

    def test_malformed_custom_messages_are_rejected(self):
        too_few_fields = "P1|1|message|only|a|few|fields"

        with self.assertRaises(ProtocolError):
            decode(too_few_fields, CUSTOM_PROTOCOL)

        message = Message(
            type="message",
            sender="Alice",
            recipient="Bob",
            text="A pipe: |",
        )
        bad_escape = encode(message, CUSTOM_PROTOCOL).replace("%7C", "%ZZ", 1)

        with self.assertRaises(ProtocolError):
            decode(bad_escape, CUSTOM_PROTOCOL)


if __name__ == "__main__":
    unittest.main()