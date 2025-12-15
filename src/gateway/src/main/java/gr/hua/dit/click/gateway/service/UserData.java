package gr.hua.dit.click.gateway.service;

import java.util.Objects;

/**
 * User data.
 */
public record UserData(
    String user,
    long count,
    double ping
) {

    public UserData {
        if (user == null) throw new NullPointerException();
        if (user.isBlank()) throw new IllegalArgumentException();
        if (count < 0) throw new IllegalArgumentException();
        if (ping < 0) throw new IllegalArgumentException();
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) return false;
        final UserData that = (UserData) o;
        return Objects.equals(this.user, that.user);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(this.user);
    }
}
