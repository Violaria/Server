BEGIN IMMEDIATE;
CREATE TEMP TABLE AtApprovalReview (Safe INTEGER CHECK(Safe=1));
INSERT OR ROLLBACK INTO AtApprovalReview SELECT
    (SELECT user_version FROM pragma_user_version)=67
    AND NOT EXISTS(SELECT 1 FROM ExecutionApprovals WHERE State='Pending'
        AND json_extract(Body,'$.Preview.Phone.Action')='SendMessage');
DROP TABLE AtApprovalReview;
DROP TRIGGER StampPendingApproval;
ALTER TABLE ExecutionApprovals DROP COLUMN RequestedMs;
PRAGMA user_version=66;
COMMIT;
