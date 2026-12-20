import { useRef } from "react";
const widthKey = "groundplane.operator-chat.width";
const minWidth = 360;
const maxWidth = 720;
const boundWidth = (width: number) =>
  Math.min(maxWidth, Math.max(minWidth, width));

export function readWidth() {
  try {
    const saved = Number(localStorage.getItem(widthKey));
    if (Number.isFinite(saved) && saved > 0) return boundWidth(saved);
  } catch {
    // The preference storage can be disabled.
  }
  return 460;
}

function persistWidth(value: number) {
  try {
    localStorage.setItem(widthKey, String(value));
  } catch {
    // Saving the preference is optional.
  }
}

export function ChatResizeHandle({
  id,
  width,
  setWidth,
}: {
  id: string;
  width: number;
  setWidth: (width: number) => void;
}) {
  const pointer = useRef<{ x: number; width: number } | null>(null);
  return (
    <div
      className="absolute inset-y-0 -left-1 z-10 hidden w-2 cursor-col-resize touch-none outline-none hover:bg-primary/15 focus-visible:bg-primary/25 xl:block"
      role="separator"
      aria-label="Resize AI Chat panel"
      aria-controls={id}
      aria-orientation="vertical"
      aria-valuemin={minWidth}
      aria-valuemax={maxWidth}
      aria-valuenow={width}
      tabIndex={0}
      onPointerDown={(event) => {
        if (event.button !== 0) return;
        pointer.current = {
          x: event.clientX,
          width: event.currentTarget.parentElement?.clientWidth ?? width,
        };
        event.currentTarget.setPointerCapture(event.pointerId);
      }}
      onPointerMove={(event) => {
        if (pointer.current)
          setWidth(
            boundWidth(
              pointer.current.width + pointer.current.x - event.clientX,
            ),
          );
      }}
      onLostPointerCapture={() => {
        pointer.current = null;
        persistWidth(width);
      }}
      onKeyDown={(event) => {
        const next =
          event.key === "ArrowLeft"
            ? width + 24
            : event.key === "ArrowRight"
              ? width - 24
              : event.key === "Home"
                ? minWidth
                : event.key === "End"
                  ? maxWidth
                  : null;
        if (next === null) return;
        event.preventDefault();
        setWidth(boundWidth(next));
        persistWidth(boundWidth(next));
      }}
    />
  );
}
