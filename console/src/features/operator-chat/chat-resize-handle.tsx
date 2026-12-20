import { useEffect, useRef, useState } from "react";

const widthKey = "groundplane.operator-chat.width";
const minWidth = 360;
const maxDockWidth = () =>
  Math.max(minWidth, Math.min(720, Math.floor(window.innerWidth * 0.42)));

function readWidth() {
  try {
    const saved = Number(localStorage.getItem(widthKey));
    if (Number.isFinite(saved) && saved >= minWidth) return saved;
  } catch {
    // The preference storage can be disabled.
  }
  return 460;
}

export function useChatWidth() {
  const [preferred, setWidth] = useState(readWidth);
  const [maxWidth, setMaxWidth] = useState(maxDockWidth);
  useEffect(() => {
    const update = () => setMaxWidth(maxDockWidth());
    window.addEventListener("resize", update);
    return () => window.removeEventListener("resize", update);
  }, []);
  return { width: Math.min(preferred, maxWidth), maxWidth, setWidth };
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
  maxWidth,
  setWidth,
}: { id: string } & ReturnType<typeof useChatWidth>) {
  const boundWidth = (value: number) =>
    Math.min(maxWidth, Math.max(minWidth, value));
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
        const value = boundWidth(next);
        setWidth(value);
        persistWidth(value);
      }}
    />
  );
}
