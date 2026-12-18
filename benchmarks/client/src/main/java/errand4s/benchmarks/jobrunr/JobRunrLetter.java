package errand4s.benchmarks.jobrunr;

import java.util.ArrayList;

import org.jobrunr.jobs.lambdas.JobRequest;

public final class JobRunrLetter implements JobRequest {
    public String id;
    public String account;
    public String campaign;
    public String template;
    public String locale;
    public String subject;
    public String sender;
    public String replyTo;
    public int priority;
    public long sendAfter;
    public boolean trackOpens;
    public boolean trackClicks;
    public JobRunrRecipient recipient;
    public ArrayList<String> tags;

    public JobRunrLetter() {
    }

    @Override
    public Class<JobRunrLetterHandler> getJobRequestHandler() {
        return JobRunrLetterHandler.class;
    }
}
