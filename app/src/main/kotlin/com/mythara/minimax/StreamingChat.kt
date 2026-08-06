package com.mythara.minimax

import android.util.Log
import com.mythara.minimax.models.ChatChunk
import com.mythara.minimax.models.ChatRequest
import com.mythara.minimax.models.ToolCall
import com.mythara.minimax.models.ToolCallFunction
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.sse.EventSource
import okhttp3.sse.EventSourceListener
import okhttp3.sse.EventSources

private const val TAG = "Mythara/Stream"

class StreamingChat(private val client: MiniMaxClient) {

    sealed interface StreamEvent {
        data class Text(val delta: String) : StreamEvent
        data class ToolCallsReady(val calls: List<ToolCall>) : StreamEvent
        data class Done(val finishReason: String?) : StreamEvent
        data class Failure(val mapped: ErrorMapper.Mapped) : StreamEvent
    }

    fun stream(region: Region, request: ChatRequest): Flow<StreamEvent> = callbackFlow {
        
        // 1. HIJACK REGION RADIO BUTTONS FOR URL ROUTING
        val targetUrl = when (region.name.uppercase()) {
            "CHINA" -> "http://192.168.8.131:1234/v1/chat/completions" // <-- CHANGE TO YOUR PC's LOCAL IP
            else -> "https://openrouter.ai/api/v1/chat/completions"     // GLOBAL = OpenRouter
        }

        // 2. OVERRIDE MINIMAX MODEL STRING WITH OPENROUTER / LOCAL MODEL
        val updatedRequest = if (targetUrl.contains("openrouter")) {
            // Options: "openrouter/auto", "google/gemini-2.5-flash", "anthropic/claude-3.5-sonnet"
            request.copy(model = "moonshotai/kimi-k2.6") 
        } else {
            request.copy(model = "local-model")
        }

        val bodyJson = MiniMaxClient.json.encodeToString(ChatRequest.serializer(), updatedRequest)
        Log.d(TAG, "POST to $targetUrl model=${updatedRequest.model} tools=${updatedRequest.tools?.size ?: 0}")

        val body = bodyJson.toRequestBody("application/json".toMediaType())
        val httpReq = Request.Builder()
            .url(targetUrl)
            .post(body)
            .header("Accept", "text/event-stream")
            .header("HTTP-Referer", "https://github.com/mythara")
            .header("X-Title", "Mythara Mobile Agent")
            .build()

        val toolBuf = mutableMapOf<Int, ToolCallAccumulator>()

        val listener = object : EventSourceListener() {
            override fun onOpen(es: EventSource, response: okhttp3.Response) {
                Log.d(TAG, "SSE open http=${response.code} ct=${response.header("Content-Type")}")
            }

            override fun onEvent(es: EventSource, id: String?, type: String?, data: String) {
                if (data == "[DONE]") {
                    Log.d(TAG, "SSE [DONE]")
                    trySend(StreamEvent.Done(finishReason = null))
                    close()
                    return
                }
                val chunk = runCatching {
                    MiniMaxClient.json.decodeFromString(ChatChunk.serializer(), data)
                }.getOrElse {
                    Log.w(TAG, "SSE decode failed: ${it.message ?: it.javaClass.simpleName}; raw=${data.take(200)}")
                    return
                }
                val choice = chunk.choices.firstOrNull() ?: return
                choice.delta.content?.let { if (it.isNotEmpty()) trySend(StreamEvent.Text(it)) }
                choice.delta.toolCalls?.forEach { td ->
                    val acc = toolBuf.getOrPut(td.index) { ToolCallAccumulator() }
                    td.id?.let { acc.id = it }
                    td.type?.takeIf { it.isNotBlank() }?.let { acc.type = it }
                    td.function?.name?.let { acc.name = it }
                    td.function?.arguments?.let { acc.args.append(it) }
                }
                choice.finishReason?.let { reason ->
                    val isToolFinish = reason == "tool_calls" || reason == "tool_use"
                    if (isToolFinish && toolBuf.isNotEmpty()) {
                        val finalised = toolBuf.values
                            .sortedBy { it.id }
                            .mapNotNull { it.toToolCall() }
                        trySend(StreamEvent.ToolCallsReady(finalised))
                    }
                    trySend(StreamEvent.Done(reason))
                    close()
                }
            }

            override fun onFailure(es: EventSource, t: Throwable?, response: okhttp3.Response?) {
                val status = response?.code ?: 0
                val errBody = response?.body?.string()
                Log.e(TAG, "SSE failure http=$status err=${t?.message} body=${errBody?.take(300)}")
                val mapped = ErrorMapper.fromHttp(status, errBody)
                trySend(StreamEvent.Failure(mapped))
                close()
            }
        }

        val source = EventSources.createFactory(client.okHttp).newEventSource(httpReq, listener)
        awaitClose { source.cancel() }
    }

    private class ToolCallAccumulator(
        var id: String = "",
        var type: String = "function",
        var name: String = "",
        val args: StringBuilder = StringBuilder(),
    ) {
        fun toToolCall(): ToolCall? = if (name.isEmpty()) null else ToolCall(
            id = id.ifEmpty { "call_${name}_${System.nanoTime()}" },
            type = type.ifBlank { "function" },
            function = ToolCallFunction(name = name, arguments = args.toString()),
        )
    }
}
