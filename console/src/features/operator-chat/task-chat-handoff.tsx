import {
  createContext,
  useContext,
  useState,
  type Dispatch,
  type ReactNode,
  type SetStateAction,
} from "react";

export type ChatTaskAttachment = { taskId: string };

const TaskChatHandoffContext = createContext<{
  available: boolean;
  setAvailable: (available: boolean) => void;
  request?: ChatTaskAttachment;
  setRequest: Dispatch<SetStateAction<ChatTaskAttachment | undefined>>;
} | null>(null);

export function TaskChatHandoffProvider({ children }: { children: ReactNode }) {
  const [available, setAvailable] = useState(false);
  const [request, setRequest] = useState<ChatTaskAttachment>();
  return (
    <TaskChatHandoffContext.Provider
      value={{ available, setAvailable, request, setRequest }}
    >
      {children}
    </TaskChatHandoffContext.Provider>
  );
}

export function useTaskChatHandoff() {
  return useContext(TaskChatHandoffContext);
}
