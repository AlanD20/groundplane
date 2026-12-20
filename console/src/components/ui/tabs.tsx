"use client";

import { cn } from "@/lib/utils";
import { Tabs as TabsPrimitive } from "@base-ui/react/tabs";
import { createContext, useContext } from "react";

const Tabs = TabsPrimitive.Root;
const TabsStyle = createContext<"pills" | "underline">("pills");

function TabsList({
  className,
  variant = "pills",
  ...props
}: TabsPrimitive.List.Props & { variant?: "pills" | "underline" }) {
  return (
    <TabsStyle.Provider value={variant}>
      <TabsPrimitive.List
        className={cn(
          "relative flex items-center overflow-x-auto border-b border-border",
          variant === "underline" ? "gap-6 pb-0" : "w-fit max-w-full gap-0.5 rounded-lg border bg-card p-1",
          className,
        )}
        {...props}
      />
    </TabsStyle.Provider>
  );
}

function TabsTab({ className, ...props }: TabsPrimitive.Tab.Props) {
  const variant = useContext(TabsStyle);
  return (
    <TabsPrimitive.Tab
      className={cn(
        "relative inline-flex cursor-pointer select-none items-center justify-center gap-1.5 whitespace-nowrap text-xs font-medium text-muted-foreground outline-none transition-colors duration-150 hover:text-foreground",
        "focus-visible:text-foreground focus-visible:ring-1 focus-visible:ring-inset focus-visible:ring-ring/70",
        variant === "underline"
          ? "rounded-none border-b-2 border-transparent px-0 pb-3 pt-1 font-medium data-[active]:border-primary data-[active]:text-primary"
          : "rounded-md px-3 py-2 hover:bg-muted data-[active]:bg-accent data-[active]:text-accent-foreground",
        "[&_svg]:size-4",
        className,
      )}
      {...props}
    />
  );
}

function TabsPanel({ className, ...props }: TabsPrimitive.Panel.Props) {
  return (
    <TabsPrimitive.Panel className={cn("outline-none", className)} {...props} />
  );
}

export { Tabs, TabsList, TabsPanel, TabsTab };
