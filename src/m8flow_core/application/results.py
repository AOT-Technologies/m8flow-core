#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

"""Typed results returned by public commands."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from m8flow_core.models.process_instance import ProcessInstanceModel


@dataclass(frozen=True, slots=True)
class ProcessInstanceStartResult:
    """A process instance and whether this request created it."""

    instance: ProcessInstanceModel
    created: bool

    def __getattr__(self, name: str) -> Any:
        """Preserve direct model attribute access while exposing creation state."""
        return getattr(self.instance, name)
