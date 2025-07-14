import { useContext, useState } from 'react';
import { Button } from '@/components/ui/button';
import { makeRequest } from '@/lib/api';
import { Check, X } from 'lucide-react';
import { TaskDetailsContext, TaskAttemptDataContext } from '@/components/context/taskDetailsContext.ts';
import type { NormalizedConversation } from 'shared/types.ts';

interface PlanApprovalUIProps {
  conversation: NormalizedConversation;
}

export function PlanApprovalUI({ conversation }: PlanApprovalUIProps) {
  const { task, projectId } = useContext(TaskDetailsContext);
  const { attemptData } = useContext(TaskAttemptDataContext);
  const [isApproving, setIsApproving] = useState(false);
  const [showFeedback, setShowFeedback] = useState(false);
  const [feedback, setFeedback] = useState('');

  // Check if task is in review and has a plan presentation
  const shouldShowApproval = task.status === 'inreview' && conversation.entries.some(entry => 
    entry.entry_type.type === 'tool_use' && 
    entry.entry_type.action_type.action === 'plan_presentation'
  );

  // Find the plan content
  const planEntry = conversation.entries.find(entry => 
    entry.entry_type.type === 'tool_use' && 
    entry.entry_type.action_type.action === 'plan_presentation'
  );

  const planContent = planEntry && planEntry.entry_type.type === 'tool_use' ? 
    (planEntry.entry_type.action_type as { action: 'plan_presentation'; plan: string }).plan : 
    null;

  const handleApprovePlan = async () => {
    setIsApproving(true);
    try {
      // Get the attempt ID from the coding agent process
      const codingProcess = attemptData.processes.find(
        p => p.process_type === 'codingagent' && p.executor_type === 'claudeplan'
      );
      
      if (!codingProcess) {
        console.error('No coding process found for plan approval');
        return;
      }
      
      const response = await makeRequest(
        `/api/projects/${projectId}/tasks/${task.id}/attempts/${codingProcess.task_attempt_id}/approve-plan`,
        {
          method: 'POST',
          body: JSON.stringify({ approve: true }),
        }
      );

      if (response.ok) {
        const result = await response.json();
        if (result.success) {
          // Plan approved and new task created
          console.log('Plan approved successfully:', result.message);
          // Refresh the page to show the updated state
          window.location.reload();
        } else {
          console.error('Failed to approve plan:', result.message);
        }
      } else {
        console.error('Failed to approve plan');
      }
    } catch (error) {
      console.error('Error approving plan:', error);
    } finally {
      setIsApproving(false);
    }
  };

  const handleDeclinePlan = async () => {
    setIsApproving(true);
    try {
      // Get the attempt ID from the coding agent process
      const codingProcess = attemptData.processes.find(
        p => p.process_type === 'codingagent' && p.executor_type === 'claudeplan'
      );
      
      if (!codingProcess) {
        console.error('No coding process found for plan approval');
        return;
      }
      
      const response = await makeRequest(
        `/api/projects/${projectId}/tasks/${task.id}/attempts/${codingProcess.task_attempt_id}/approve-plan`,
        {
          method: 'POST',
          body: JSON.stringify({
            approve: false,
            feedback: feedback || 'Please revise the plan.',
          }),
        }
      );

      if (response.ok) {
        window.location.reload();
      } else {
        console.error('Failed to decline plan');
      }
    } catch (error) {
      console.error('Error declining plan:', error);
    } finally {
      setIsApproving(false);
      setShowFeedback(false);
      setFeedback('');
    }
  };

  if (!shouldShowApproval || !planContent) {
    return null;
  }

  return (
    <div className="mt-4 p-3 bg-yellow-50 dark:bg-yellow-950/20 border border-yellow-200 dark:border-yellow-800 rounded-md sticky bottom-0 z-10">
      <div className="text-sm text-yellow-800 dark:text-yellow-200 font-medium mb-2">
        Plan Approval Required
      </div>
      
      {showFeedback ? (
        <div className="space-y-2">
          <textarea
            value={feedback}
            onChange={(e) => setFeedback(e.target.value)}
            className="w-full px-2 py-1 border rounded text-sm"
            rows={2}
            placeholder="Provide feedback for plan revision..."
          />
          <div className="flex gap-2">
            <Button
              onClick={handleDeclinePlan}
              disabled={isApproving}
              variant="destructive"
              size="sm"
              className="flex items-center gap-1 text-xs"
            >
              <X className="h-3 w-3" />
              {isApproving ? 'Declining...' : 'Decline'}
            </Button>
            <Button
              onClick={() => setShowFeedback(false)}
              variant="outline"
              size="sm"
              disabled={isApproving}
              className="text-xs"
            >
              Cancel
            </Button>
          </div>
        </div>
      ) : (
        <div className="flex gap-2">
          <Button
            onClick={handleApprovePlan}
            disabled={isApproving}
            variant="default"
            size="sm"
            className="flex items-center gap-1 text-xs bg-green-600 hover:bg-green-700"
          >
            <Check className="h-3 w-3" />
            {isApproving ? 'Approving...' : 'Approve'}
          </Button>
          <Button
            onClick={() => setShowFeedback(true)}
            disabled={isApproving}
            variant="outline"
            size="sm"
            className="flex items-center gap-1 text-xs"
          >
            <X className="h-3 w-3" />
            Decline
          </Button>
        </div>
      )}
    </div>
  );
}