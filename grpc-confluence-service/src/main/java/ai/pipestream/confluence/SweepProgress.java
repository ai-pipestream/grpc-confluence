package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.confluence.v1.SweptListing;

import java.io.IOException;
import java.io.Serial;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.Consumer;

/**
 * How far the full sweep of one space got in the listings of its pages and blog posts. A listing
 * goes on at the first page with an item that was not read, whatever later items were.
 */
final class SweepProgress {

    /** Confluence did not take the cursor a listing of the sweep goes on from. */
    static final class ExpiredException extends IOException {
        /** Serialization identifier. */
        @Serial
        private static final long serialVersionUID = 1L;

        ExpiredException(IOException cause) {
            super("Confluence no longer takes the cursor the sweep goes on from: " + cause.getMessage(), cause);
        }
    }

    /** One listing of the space. */
    final class Listing {

        private final boolean pages;
        /** The pages of the listing with an item that was not read, and those after them. */
        private final Deque<Batch> open = new ArrayDeque<>();

        private Listing(boolean pages) {
            this.pages = pages;
        }

        /** Where the listing goes on: the {@code cursor} parameter, empty for its start. */
        String cursor() {
            return at().getCursor();
        }

        /** Whether every item of the listing was read. */
        boolean completed() {
            return at().getCompleted();
        }

        private SweptListing at() {
            synchronized (SweepProgress.this) {
                return pages ? sweep.getPages() : sweep.getBlogPosts();
            }
        }

        /**
         * A page of the listing is there, and its items are read next.
         *
         * @param items how many it holds
         * @param next the {@code cursor} parameter of the page after it; null when it is the last
         * @return the page, to be told of each item that was read
         */
        Batch listed(int items, String next) {
            synchronized (SweepProgress.this) {
                Batch batch = new Batch(this, items, next);
                open.add(batch);
                settle();
                return batch;
            }
        }

        private void settle() {
            boolean moved = false;
            while (!open.isEmpty() && open.element().left == 0) {
                String next = open.remove().next;
                SweptListing at = next == null ? SweptListing.newBuilder().setCompleted(true).build()
                        : SweptListing.newBuilder().setCursor(next).build();
                if (pages) {
                    sweep.setPages(at);
                } else {
                    sweep.setBlogPosts(at);
                }
                moved = true;
            }
            boolean both = sweep.getPages().getCompleted() && sweep.getBlogPosts().getCompleted();
            boolean within = !sweep.getPages().getCursor().isEmpty() || !sweep.getBlogPosts().getCursor().isEmpty();
            if (moved && within && !both) {
                out.accept(sweep.build());
            }
        }
    }

    /** One page of a listing. */
    final class Batch {

        private final Listing listing;
        private final String next;
        private int left;

        private Batch(Listing listing, int items, String next) {
            this.listing = listing;
            this.left = items;
            this.next = next;
        }

        /** One of its items, and what hangs on it, was sent or reported as unread. */
        void read() {
            synchronized (SweepProgress.this) {
                left--;
                listing.settle();
            }
        }
    }

    private final Listing pages = new Listing(true);
    private final Listing blogPosts = new Listing(false);
    private final SpaceSweep.Builder sweep;
    private final Consumer<SpaceSweep> out;

    /**
     * Begins a sweep, or goes on with one.
     *
     * @param sweep when the sweep began, and where its listings go on
     * @param out takes the sweep each time a listing got further and one of them is between two pages; called by
     *        one thread at a time
     */
    SweepProgress(SpaceSweep sweep, Consumer<SpaceSweep> out) {
        this.sweep = sweep.toBuilder();
        this.out = out;
    }

    /** The listing of the pages. */
    Listing pages() {
        return pages;
    }

    /** The listing of the blog posts. */
    Listing blogPosts() {
        return blogPosts;
    }
}
