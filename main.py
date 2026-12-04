"""Run protocol round-trip demonstrations and basic checks."""

from protocols import (
    CUSTOM_PROTOCOL,
    JSON_PROTOCOL,
    SUPPORTED_PROTOCOLS,
    Message,
    ProtocolError,
    decode,
    encode,
)


def check_round_trip(message: Message) -> None:
    """Check that each protocol preserves the complete message."""

    print(f"\nMessage type: {message.type}")

    for protocol in SUPPORTED_PROTOCOLS:
        wire_text = encode(message, protocol)
        decoded_message = decode(wire_text, protocol)

        if decoded_message != message:
            raise AssertionError(
                f"{protocol} did not preserve the original message"
            )

        wire_size = len(wire_text.encode("utf-8"))
        print(f"  {protocol}: {wire_size} bytes")
        print(f"    Encoded: {wire_text}")
        print(f"    Decoded: {decoded_message}")


def check_invalid_payloads() -> None:
    """Confirm that malformed payloads are rejected."""

    invalid_examples = (
        (JSON_PROTOCOL, '{"type":"message","type":"ack"}'),
        (CUSTOM_PROTOCOL, "P1|1|message|only|a|few|fields"),
    )

    for protocol, payload in invalid_examples:
        try:
            decode(payload, protocol)
        except ProtocolError as exc:
            print(f"\nRejected malformed {protocol} payload: {exc}")
        else:
            raise AssertionError(
                f"{protocol} accepted a malformed payload"
            )


def main() -> None:
    chat_message = Message(
        type="message",
        sender="Alice",
        recipient="Bob",
        text="Hi Bob! Here's a pipe: | and a newline:\nSecond line.",
    )

    ack_message = Message(
        type="ack",
        sender="Bob",
        ack_for=chat_message.message_id,
    )

    sync_message = Message(
        type="sync_request",
        sender="Alice",
        after_id="last-message-id",
    )

    print("Protocol comparison")
    print("===================")
    check_round_trip(chat_message)
    check_round_trip(ack_message)
    check_round_trip(sync_message)
    check_invalid_payloads()

    print("\nAll protocol checks passed.")


if __name__ == "__main__":
    main()