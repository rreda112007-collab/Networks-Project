from protocols import Message, encode, decode

message = Message(
    type="message",
    sender="Alice",
    recipient="Bob",
    text="Hi Bob!",
)

for protocol in ("json", "custom"):
    wire_text = encode(message, protocol)
    print(protocol, "format:")
    print(wire_text)
    print("Decoded message:")
    print(decode(wire_text, protocol))
    print()
