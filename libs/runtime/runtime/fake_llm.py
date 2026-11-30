from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from langchain_core.callbacks import CallbackManagerForLLMRun
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr


class ScriptedResponse(BaseModel):
    """Single deterministic response emitted by FakeChatModel."""

    model_config = ConfigDict(frozen=True)

    content: str
    input_tokens: int = Field(default=10, ge=0)
    output_tokens: int = Field(default=5, ge=0)


class FakeChatModel(BaseChatModel):
    """Deterministic zero-network ChatModel for runtime unit and integration tests."""

    responses: Sequence[ScriptedResponse] = Field(default_factory=tuple)
    default_prefix: str = "fake-response"
    _call_index: int = PrivateAttr(default=0)

    @property
    def _llm_type(self) -> str:
        return "irm-fake-chat-model"

    def _next_response(self, messages: list[BaseMessage]) -> ScriptedResponse:
        idx = self._call_index
        self._call_index += 1
        if idx < len(self.responses):
            return self.responses[idx]
        prompt_text = " ".join(str(m.content) for m in messages)
        content = f"{self.default_prefix}-{idx + 1}"
        input_tokens = max(1, len(prompt_text.split()) + 4)
        output_tokens = max(1, len(content.split()) + 2)
        return ScriptedResponse(
            content=content,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        item = self._next_response(messages)
        ai_msg = AIMessage(
            content=item.content,
            usage_metadata={
                "input_tokens": item.input_tokens,
                "output_tokens": item.output_tokens,
                "total_tokens": item.input_tokens + item.output_tokens,
            },
        )
        return ChatResult(generations=[ChatGeneration(message=ai_msg)])
