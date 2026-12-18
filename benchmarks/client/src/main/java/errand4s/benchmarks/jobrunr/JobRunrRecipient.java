package errand4s.benchmarks.jobrunr;

public final class JobRunrRecipient {
    public String email;
    public String name;
    public String timeZone;

    public JobRunrRecipient() {
    }

    public JobRunrRecipient(String email, String name, String timeZone) {
        this.email = email;
        this.name = name;
        this.timeZone = timeZone;
    }
}
