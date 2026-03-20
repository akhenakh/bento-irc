# Bento IRC Plugin

A custom [Bento](https://github.com/warpstreamlabs/bento) plugin module that provides robust `irc` input and output components. It uses the `github.com/fluffle/goirc` client library to interact with IRC networks.

## Features

* **IRC Input**: Read messages from a specific IRC channel and ingest them into your Bento pipeline as structured JSON.
* **IRC Output**: Send messages to an IRC channel. Supports dynamic routing (sending to different channels per message) based on the JSON payload.
* **Connection Reuse**: Both the input and output can share a single, thread-safe TCP connection to the IRC server. 
* **Auto-Reconnect**: Fully integrated with Bento's native connection management. Automatically handles disconnects, retries, and backoffs without dropping messages.

## Building and Running

Because this is a custom Bento plugin, you need to compile it into a custom Bento binary. 

1. Ensure your `main.go` imports this plugin package alongside the standard Bento components:
   ```go
   package main

   import (
       "context"
       "github.com/warpstreamlabs/bento/public/service"
       
       _ "github.com/warpstreamlabs/bento/public/components/all"
       
       _ "github.com/akhenakh/bento-irc/irc"
   )

   func main() {
       service.RunCLI(context.Background())
   }
   ```

2. Build the binary:
   ```bash
   go build -o bento-irc main.go
   ```

3. Run it with your configuration:
   ```bash
   ./bento-irc -c config.yaml
   ```

## Configuration Examples

### 1. Bidirectional Bot (Connection Reuse)
The most powerful way to use this plugin is to read and write using a single shared connection. By setting `reuse_connection: true` on the output, it will piggyback on the connection established by the input.

```yaml
input:
  irc:
    server: "irc.libera.chat:6667"
    nickname: "bento_bot"
    nickserv: "mySecretPassword123" # Optional
    channel: "#bento-in"

pipeline:
  processors:
    # Example: A simple echo bot that replies to the sender's channel
    - mapping: |
        root = this
        root.target = this.target
        root.text = "I heard you say: " + this.text

output:
  irc:
    reuse_connection: true
    # server, nickname, and channel are inherited from the input
```

### 2. Standalone Output
You can use the output entirely on its own to push alerts or logs to an IRC channel.

```yaml
output:
  irc:
    server: "irc.libera.chat:6667"
    nickname: "bento_alerts"
    channel: "#bento-alerts"
```

### 3. Libera.Chat using TLS
To securely connect to servers that support TLS, enable the `tls.enabled` flag and point the server field to the SSL port (commonly `6697`, `7000`, or `7070`).

```yaml
input:
  irc:
    server: "irc.libera.chat:6697"
    nickname: "bento_bot"
    channel: "#bento-chat"
    tls:
      enabled: true
      skip_cert_verify: false

## Message Formats

### Input Payload
When the `irc` input reads a message from a channel, it pushes a JSON object into the Bento pipeline with the following schema:
```json
{
  "nick": "some_user",
  "target": "#bento-in",
  "text": "Hello world!",
  "time": "2023-10-25T15:04:05Z"
}
```

### Output Payload
The `irc` output accepts two types of payloads:

1. **Structured JSON (Dynamic Routing)**: If the message is a JSON object containing `text`, it will be parsed. If `target` is provided, it overrides the default channel configured in the YAML.
   ```json
   {
     "target": "#custom-channel",
     "text": "This message goes to a specific channel"
   }
   ```
2. **Raw Text**: If the payload is not JSON (or lacks the `text` field), the entire raw payload is sent as a string to the default `channel` specified in the config.

## Testing

The plugin includes an embedded mock IRC TCP server to verify connection multiplexing, message parsing, and routing logic.

Run the tests using standard Go tools:

```bash
go test -v ./plugins/...
```
