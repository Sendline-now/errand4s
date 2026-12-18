package errand4s.benchmarks.jobrunr;

import java.util.function.Consumer;

import org.jobrunr.jobs.lambdas.JobRequestHandler;

public final class JobRunrLetterHandler implements JobRequestHandler<JobRunrLetter> {
    public static volatile Consumer<JobRunrLetter> onRun = letter -> {
    };

    @Override
    public void run(JobRunrLetter letter) {
        onRun.accept(letter);
    }
}
