using System;
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;

namespace WebSocketExample.Services;

public class ChatConnectionService
{
    private readonly ConcurrentDictionary<string, WebSocket> _sockets = new();

    private readonly List<string> _history = new();
    private readonly object _LockHistory = new();
    private const int _maxHistory = 100;
    public string AddSocket(WebSocket socket)
    {
        string connectionId = Guid.NewGuid().ToString();
        _sockets.TryAdd(connectionId, socket);
        return connectionId;
    }

    public async Task RemoveWebSokcet(string connectionId)
    {
        if (_sockets.TryRemove(connectionId, out var socket))
        {
            if (socket.State == WebSocketState.Open)
            {
                await socket.CloseAsync(
                    closeStatus: WebSocketCloseStatus.NormalClosure,
                    statusDescription: "Connection closed by server",
                    cancellationToken: CancellationToken.None
                );
            }
            socket.Dispose();
        }
    }


    private static async Task SendToSocket(WebSocket socket, string message)
    {
        if (socket.State != WebSocketState.Open) return;

        byte[] buffer = Encoding.UTF8.GetBytes(message);
        var segment = new ArraySegment<byte>(buffer);

        await socket.SendAsync(
            buffer: segment,
            messageType: WebSocketMessageType.Text,
            endOfMessage: true,
            cancellationToken: CancellationToken.None
        );
    }

    public async Task SendHistoryToSocket(string connectionId)
    {
        if (!_sockets.TryGetValue(connectionId, out var socket)) return;

        if (socket.State != WebSocketState.Open) return;

        List<string> historyCopy;
        lock (_LockHistory)
        {
            historyCopy = _history.ToList();
        }

        foreach (var msg in historyCopy)
        {
            if (socket.State != WebSocketState.Open) break;
            await SendToSocket(socket, msg);
        }

    }



    public async Task BroadcastManager(string message)
    {
        lock (_LockHistory)
        {
            _history.Add(message);
            if (_history.Count > _maxHistory)
            {
                _history.RemoveAt(0);
            }
        }
        byte[] buffer = Encoding.UTF8.GetBytes(message);
        var segment = new ArraySegment<byte>(buffer);

        foreach (var pair in _sockets)
        {
            var socket = pair.Value;
            if (socket.State == WebSocketState.Open)
            {
                await socket.SendAsync(
                    buffer: segment,
                    messageType: WebSocketMessageType.Text,
                    endOfMessage: true,
                    cancellationToken: CancellationToken.None
                );
            }
        }
    }
}
