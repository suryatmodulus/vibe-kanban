import {
  useCallback,
  useContext,
  useEffect,
  useState,
  useMemo,
  useRef,
} from 'react';
import { Hammer } from 'lucide-react';
import { makeRequest } from '@/lib/api.ts';
import { MarkdownRenderer } from '@/components/ui/markdown-renderer.tsx';
import { applyPatch, type Operation } from 'fast-json-patch';
import { cn } from '@/lib/utils.ts';
import type {
  ApiResponse,
  ExecutionProcess,
  NormalizedConversation,
  NormalizedEntry,
  WorktreeDiff,
} from 'shared/types.ts';

// Extended response type that includes WAL for resumable streaming
interface NormalizedConversationWithWal {
  entries: NormalizedEntry[];
  session_id?: string | null;
  executor_type: string;
  prompt?: string | null;
  summary?: string | null;
  // WAL patches for ongoing streams (only present if execution is still running)
  wal?: Array<{
    batch_id: number;
    patches: Operation[];
  }> | null;
}
import { TaskDetailsContext } from '@/components/context/taskDetailsContext.ts';
import DisplayConversationEntry from '@/components/tasks/TaskDetails/DisplayConversationEntry.tsx';

interface NormalizedConversationViewerProps {
  executionProcess: ExecutionProcess;
  onConversationUpdate?: () => void;
  diff?: WorktreeDiff | null;
  isBackgroundRefreshing?: boolean;
  diffDeletable?: boolean;
}

export function NormalizedConversationViewer({
  executionProcess,
  diffDeletable,
  onConversationUpdate,
}: NormalizedConversationViewerProps) {
  const { projectId } = useContext(TaskDetailsContext);
  const [conversation, setConversation] =
    useState<NormalizedConversation | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  // SSE Connection Manager - production-ready with reconnection and resilience
  const sseManagerRef = useRef<{
    connection: EventSource | null;
    isActive: boolean;
    highestBatchId: number;
    reconnectAttempts: number;
    reconnectTimeout: number | null;
    processId: string;
    processStatus: string;
    isStrictModeSecondMount: boolean;
  }>({
    connection: null,
    isActive: false,
    highestBatchId: 0,
    reconnectAttempts: 0,
    reconnectTimeout: null,
    processId: executionProcess.id,
    processStatus: executionProcess.status,
    isStrictModeSecondMount: false,
  });

  // SSE Connection Manager with Production-Ready Resilience
  const createSSEConnection = useCallback(
    (processId: string, projectId: string): EventSource => {
      const url = `/api/projects/${projectId}/execution-processes/${processId}/normalized-logs/stream`;
      console.log(`🚀 SSE: Creating connection for process ${processId}`);
      return new EventSource(url);
    },
    []
  );

  const scheduleReconnect = useCallback(
    (processId: string, projectId: string) => {
      const manager = sseManagerRef.current;

      // Clear any existing reconnection timeout
      if (manager.reconnectTimeout) {
        clearTimeout(manager.reconnectTimeout);
      }

      // Exponential backoff: 1s, 2s, 4s, 8s, max 30s
      const delay = Math.min(
        1000 * Math.pow(2, manager.reconnectAttempts),
        30000
      );
      manager.reconnectAttempts++;

      console.log(
        `🔄 SSE: Scheduling reconnect attempt ${manager.reconnectAttempts} in ${delay}ms`
      );

      manager.reconnectTimeout = window.setTimeout(() => {
        if (manager.processStatus === 'running') {
          console.log(`🔄 SSE: Attempting reconnect for ${processId}`);
          establishSSEConnection(processId, projectId);
        }
      }, delay);
    },
    []
  );

  const establishSSEConnection = useCallback(
    (processId: string, projectId: string) => {
      const manager = sseManagerRef.current;

      // Close existing connection if any
      if (manager.connection) {
        manager.connection.close();
        manager.connection = null;
        manager.isActive = false;
      }

      const es = createSSEConnection(processId, projectId);
      manager.connection = es;

      es.onopen = () => {
        console.log(`✅ SSE: Connected to ${processId}`);
        manager.isActive = true;
        manager.reconnectAttempts = 0; // Reset on successful connection

        if (manager.reconnectTimeout) {
          clearTimeout(manager.reconnectTimeout);
          manager.reconnectTimeout = null;
        }
      };

      es.addEventListener('patch', (evt) => {
        try {
          const batchData = JSON.parse((evt as MessageEvent).data);
          const { batch_id, patches } = batchData;

          // Skip duplicates - use manager's batch tracking
          if (batch_id && batch_id <= manager.highestBatchId) {
            console.log(
              `⏭️ SSE: Skipping duplicate batch_id=${batch_id} (current=${manager.highestBatchId})`
            );
            return;
          }

          // Update cursor BEFORE processing
          if (batch_id) {
            manager.highestBatchId = batch_id;
            console.log(`📍 SSE: Processing batch_id=${batch_id}`);
          }

          setConversation((prev) => {
            if (!prev) return prev;

            try {
              const updated = applyPatch(
                JSON.parse(JSON.stringify(prev)),
                patches
              ).newDocument as NormalizedConversation;

              updated.entries = updated.entries.filter(Boolean);

              console.log(
                `🔧 SSE: Applied batch_id=${batch_id}, entries: ${updated.entries.length}`
              );

              if (onConversationUpdate) {
                setTimeout(onConversationUpdate, 0);
              }

              return updated;
            } catch (patchError) {
              console.warn('❌ SSE: Patch failed:', patchError);
              // Reset cursor on failure
              if (batch_id && batch_id > 0) {
                manager.highestBatchId = batch_id - 1;
              }
              return prev;
            }
          });
        } catch (e) {
          console.warn('❌ SSE: Parse failed:', e);
        }
      });

      es.onerror = () => {
        console.warn(`🔌 SSE: Connection lost for ${processId}`);
        manager.connection = null;
        manager.isActive = false;

        // Only attempt reconnection if process is still running
        if (manager.processStatus === 'running') {
          scheduleReconnect(processId, projectId);
        }
      };

      return es;
    },
    [createSSEConnection, scheduleReconnect, onConversationUpdate]
  );

  // Helper functions for SSE manager
  const getConnection = () => sseManagerRef.current.connection;
  const isSSEActive = () => sseManagerRef.current.isActive;
  const setProcessId = (id: string) => {
    sseManagerRef.current.processId = id;
  };
  const setProcessStatus = (status: string) => {
    sseManagerRef.current.processStatus = status;
  };

  const fetchNormalizedLogs = useCallback(
    async (isPolling = false) => {
      // Don't fetch if SSE is active for running process
      if (isSSEActive() && executionProcess.status === 'running') {
        return;
      }

      try {
        if (!isPolling) {
          setLoading(true);
          setError(null);
        }

        const response = await makeRequest(
          `/api/projects/${projectId}/execution-processes/${executionProcess.id}/normalized-logs`
        );

        if (response.ok) {
          const result: ApiResponse<NormalizedConversationWithWal> =
            await response.json();
          if (result.success && result.data) {
            const data = result.data;

            setConversation((prev) => {
              const newConversation: NormalizedConversation = {
                entries: data.entries.filter(Boolean),
                session_id: data.session_id ?? null,
                executor_type: data.executor_type,
                prompt: data.prompt ?? null,
                summary: data.summary ?? null,
              };

              if (!isPolling) {
                console.log(
                  `📄 Loaded ${newConversation.entries.length} entries`
                );
              }

              // Only update if content changed
              if (
                !prev ||
                JSON.stringify(prev) !== JSON.stringify(newConversation)
              ) {
                if (onConversationUpdate) {
                  setTimeout(onConversationUpdate, 0);
                }
                return newConversation;
              }
              return prev;
            });
          } else if (!isPolling) {
            setError(result.message || 'Failed to fetch normalized logs');
          }
        } else if (!isPolling) {
          const errorText = await response.text();
          setError(`Failed to fetch logs: ${errorText || response.statusText}`);
        }
      } catch (err) {
        if (!isPolling) {
          setError(
            `Error: ${err instanceof Error ? err.message : 'Unknown error'}`
          );
        }
      } finally {
        if (!isPolling) {
          setLoading(false);
        }
      }
    },
    [executionProcess.id, projectId, onConversationUpdate] // Removed problematic deps
  );

  // Initial fetch
  useEffect(() => {
    fetchNormalizedLogs();
  }, [fetchNormalizedLogs]);

  // Process change detection and cleanup
  useEffect(() => {
    const currentProcessId = executionProcess.id;
    const currentStatus = executionProcess.status;

    // Update manager state
    setProcessId(currentProcessId);
    setProcessStatus(currentStatus);

    // Close existing SSE if process changed or status changed to non-running
    const connection = getConnection();
    if (connection && currentStatus !== 'running') {
      console.log(`🔌 SSE: Closing connection - process now ${currentStatus}`);
      connection.close();
      sseManagerRef.current.connection = null;
      sseManagerRef.current.isActive = false;
    }
  }, [executionProcess.id, executionProcess.status]);

  // SSE connection management for running processes with resilience
  useEffect(() => {
    const manager = sseManagerRef.current;

    // Only SSE for running processes
    if (executionProcess.status !== 'running') {
      console.log(`🚫 SSE: Process ${executionProcess.status}, no SSE needed`);

      // Clean up any existing connection
      if (manager.connection) {
        manager.connection.close();
        manager.connection = null;
        manager.isActive = false;
      }

      // Clear reconnection timeout
      if (manager.reconnectTimeout) {
        clearTimeout(manager.reconnectTimeout);
        manager.reconnectTimeout = null;
      }

      return;
    }

    // React Strict Mode guard - prevent duplicate SSE connections during dev double-mount
    if (manager.isStrictModeSecondMount) {
      console.log(
        `🛡️  SSE: Strict Mode second mount - skipping duplicate connection`
      );
      return;
    }
    manager.isStrictModeSecondMount = true;

    // Check if connection already exists for same process ID
    if (manager.connection && manager.processId === executionProcess.id) {
      console.log(
        `⚠️  SSE: Connection already exists for ${executionProcess.id}, reusing`
      );
      return;
    }

    // Process changed - close existing and reset state
    if (manager.connection && manager.processId !== executionProcess.id) {
      console.log(
        `🔄 SSE: Switching from ${manager.processId} to ${executionProcess.id}`
      );
      manager.connection.close();
      manager.connection = null;
      manager.isActive = false;
      manager.highestBatchId = 0; // Reset cursor for new process
      manager.reconnectAttempts = 0;

      if (manager.reconnectTimeout) {
        clearTimeout(manager.reconnectTimeout);
        manager.reconnectTimeout = null;
      }
    }

    // Update manager state
    manager.processId = executionProcess.id;
    manager.processStatus = executionProcess.status;

    // Establish new connection
    establishSSEConnection(executionProcess.id, projectId);

    return () => {
      console.log(`🔌 SSE: Cleanup connection for ${executionProcess.id}`);

      // Reset Strict Mode guard for potential remount
      manager.isStrictModeSecondMount = false;

      // Close connection if it belongs to this effect
      if (manager.connection && manager.processId === executionProcess.id) {
        manager.connection.close();
        manager.connection = null;
        manager.isActive = false;
      }

      // Clear any pending reconnection
      if (manager.reconnectTimeout) {
        clearTimeout(manager.reconnectTimeout);
        manager.reconnectTimeout = null;
      }
    };
  }, [executionProcess.id, projectId, establishSSEConnection]);

  // Polling for finished processes only - no overlap with SSE
  useEffect(() => {
    // Skip if process is running or SSE is active
    if (executionProcess.status === 'running' || isSSEActive()) {
      return;
    }

    console.log(
      `🔄 POLL: Starting for finished process (${executionProcess.status})`
    );

    // Initial fetch for finished processes
    fetchNormalizedLogs();

    // Slower polling for finished processes
    const interval = setInterval(() => {
      fetchNormalizedLogs(true);
    }, 10000);

    return () => {
      console.log(`⏹️  POLL: Stopping for ${executionProcess.status}`);
      clearInterval(interval);
    };
  }, [executionProcess.status, fetchNormalizedLogs]);

  // Memoize display entries to avoid unnecessary re-renders
  // MUST be called before any conditional returns to follow Rules of Hooks
  const displayEntries = useMemo(() => {
    if (!conversation) return [];

    // Filter out any null entries that may have been created by duplicate patch application
    return conversation.entries.filter((entry): entry is NormalizedEntry =>
      Boolean(entry && (entry as NormalizedEntry).entry_type)
    );
  }, [conversation]);

  if (loading) {
    return (
      <div className="text-xs text-muted-foreground italic text-center">
        Loading conversation...
      </div>
    );
  }

  if (error) {
    return <div className="text-xs text-red-600 text-center">{error}</div>;
  }

  if (!conversation || conversation.entries.length === 0) {
    // If the execution process is still running, show loading instead of "no data"
    if (executionProcess.status === 'running') {
      return (
        <div className="text-xs text-muted-foreground italic text-center">
          Waiting for logs...
        </div>
      );
    }

    return (
      <div className="text-xs text-muted-foreground italic text-center">
        No conversation data available
      </div>
    );
  }

  return (
    <div>
      {/* Display prompt if available */}
      {conversation.prompt && (
        <div className={cn('flex items-start gap-3')}>
          <div className={cn('flex-shrink-0 mt-1')}>
            <Hammer className={cn('h-4 w-4 text-blue-600')} />
          </div>
          <div className={cn('flex-1 min-w-0')}>
            <div className={cn('text-sm whitespace-pre-wrap text-foreground')}>
              <MarkdownRenderer
                content={conversation.prompt}
                className={cn('whitespace-pre-wrap break-words')}
              />
            </div>
          </div>
        </div>
      )}

      {/* Display conversation entries */}
      <div className={cn('space-y-2')}>
        {displayEntries.map((entry, index) => (
          <DisplayConversationEntry
            key={index}
            entry={entry}
            index={index}
            diffDeletable={diffDeletable}
          />
        ))}
      </div>
    </div>
  );
}
