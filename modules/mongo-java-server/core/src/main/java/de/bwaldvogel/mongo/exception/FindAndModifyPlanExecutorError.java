package de.bwaldvogel.mongo.exception;


public class FindAndModifyPlanExecutorError extends MongoServerError {

    private static final long serialVersionUID = 1L;

    private static final String PREFIX = "Plan executor error during findAndModify :: caused by :: ";

    public FindAndModifyPlanExecutorError(MongoServerError cause) {
        super(cause.getCode(), cause.getCodeName(), PREFIX + cause.getMessageWithoutErrorCode(), cause);
    }

    @Override
    public MongoServerError getCause() {
        return (MongoServerError) super.getCause();
    }
}
