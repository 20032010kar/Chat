using System.Net;
using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using WebSocketExample.Services;

namespace WebSocketExample.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class ChatController : ControllerBase
    {
        private readonly ChatConnectionService _socketService;

        public ChatController(ChatConnectionService socketService)
        {
            _socketService = socketService;
        }
        [HttpGet]
        [Route("ws")]
        public async Task Connect([FromQuery] string username = $"user")
        {
            if (!HttpContext.WebSockets.IsWebSocketRequest)
            {
                HttpContext.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }
            
            using WebSocket webSocket = await HttpContext.WebSockets.AcceptWebSocketAsync();

            string connectionId = _socketService.AddSocket(webSocket);

            await _socketService.SendHistoryToSocket(connectionId);
            await  _socketService.BroadcastManager($"{username} joined too cool chat");

            await RecieveMessageAsync(webSocket, connectionId, username);
        }

        private async Task RecieveMessageAsync(WebSocket socket, string connectionId, string username)
        {
            var buffer = new byte[1024*4];
            try
            {
                while(socket.State == WebSocketState.Open)
                {
                    var result = await socket.ReceiveAsync(
                        buffer: new ArraySegment<byte>(buffer),
                        cancellationToken: CancellationToken.None
                    );
                    if(result.MessageType == WebSocketMessageType.Close) break;

                    if(result.MessageType == WebSocketMessageType.Text)
                    {
                        string recievedMessage = Encoding.UTF8.GetString(buffer, 0, result.Count);

                        await _socketService.BroadcastManager($"[{DateTime.Now}] {username}: {recievedMessage}");
                    }
                }
            }
            catch (System.Exception)
            {
                // якщо неочіуквано відключається користувач оброблюємо тут
            }
            finally
            {
                await _socketService.RemoveWebSokcet(connectionId);
                await _socketService.BroadcastManager($"{username} left from chat");
            }
        }
    }
}
