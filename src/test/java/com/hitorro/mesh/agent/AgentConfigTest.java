package com.hitorro.mesh.agent;

import com.hitorro.jsontypesystem.JVS;
import com.hitorro.jsontypesystem.Type;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AgentConfigTest {

    static final class StubTable implements LocalTable {
        private final String name;
        private final String partitionKey;

        StubTable(String name, String partitionKey) {
            this.name = name;
            this.partitionKey = partitionKey;
        }

        @Override public String name() { return name; }
        @Override public Type type() { return null; }
        @Override public String partitionKey() { return partitionKey; }
        @Override public Iterator<JVS> openScan() { return List.<JVS>of().iterator(); }
    }

    @Test
    void copiesAndExposesFields() {
        LocalTable local = new StubTable("docs", "p1");
        LocalTable bcast = new StubTable("dim", null);
        AgentConfig cfg = new AgentConfig("a1", Set.of("jvssql"), Duration.ofSeconds(5),
                List.of(local), List.of(bcast));

        assertThat(cfg.agentId()).isEqualTo("a1");
        assertThat(cfg.capabilities()).containsExactly("jvssql");
        assertThat(cfg.heartbeatInterval()).isEqualTo(Duration.ofSeconds(5));
        assertThat(cfg.localTables()).containsExactly(local);
        assertThat(cfg.broadcastTables()).containsExactly(bcast);

        AgentConfig four = new AgentConfig("a2", Set.of(), Duration.ofSeconds(1), List.of(local));
        assertThat(four.broadcastTables()).isEmpty();
    }

    @Test
    void isDefensivelyImmutable() {
        Set<String> caps = new LinkedHashSet<>(List.of("z", "a", "m"));
        List<LocalTable> locals = new ArrayList<>(List.of(new StubTable("docs", "p1")));
        List<LocalTable> bcasts = new ArrayList<>();
        AgentConfig cfg = new AgentConfig("a1", caps, Duration.ofSeconds(1), locals, bcasts);

        caps.add("extra");
        locals.add(new StubTable("other", "p2"));
        bcasts.add(new StubTable("dim", null));

        assertThat(cfg.capabilities()).containsExactly("z", "a", "m");
        assertThat(cfg.localTables()).hasSize(1);
        assertThat(cfg.broadcastTables()).isEmpty();
        assertThatThrownBy(() -> cfg.localTables().add(new StubTable("x", "p")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> cfg.broadcastTables().add(new StubTable("x", null)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void defaultStreamConfigIsNull() {
        assertThat(new StubTable("t", null).streamConfig()).isNull();
    }
}
