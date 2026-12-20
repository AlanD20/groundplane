'use client'

import { FileCode2 } from 'lucide-react'
import { IconTile } from '@/components/common/icon-tile'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { useId } from 'react'
import { CodeEditor } from '@/components/ui/code-editor'

// The Controller-rendered config file for a platform component — the full
// file as written, exactly like the desired-state (Blueprint) views. What
// you see here is what the Agent applies.
export function ConfigView({
  path,
  title = 'Config',
  content,
  note,
}: {
  path: string
  title?: string
  content: string
  note?: string
}) {
  const id = useId()
  return (
    <Card>
      <CardHeader className="flex-row flex-wrap items-center justify-between gap-3">
        <CardTitle className="flex min-w-0 items-center gap-2.5">
          <IconTile>
            <FileCode2 aria-hidden />
          </IconTile>
          <h2 className="min-w-0 [overflow-wrap:anywhere]">{title}</h2>
        </CardTitle>
        <code className="min-w-0 rounded-md bg-sidebar px-2 py-1 font-mono text-xs text-muted-foreground [overflow-wrap:anywhere]">
          {path}
        </code>
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        <CodeEditor id={id} label={title} value={content} language={/\.ya?ml$/.test(path) ? 'yaml' : path.endsWith('.json') ? 'json' : 'text'} readOnly />
        {note ? <p className="text-xs text-muted-foreground">{note}</p> : null}
      </CardContent>
    </Card>
  )
}
