package com.hitorro.mesh.agent;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RuntimeTableRegistryTest {

    @Test
    void registerFindUnregister() {
        RuntimeTableRegistry r = new RuntimeTableRegistry();
        AgentConfigTest.StubTable t = new AgentConfigTest.StubTable("docs", "p1");
        r.register(t);
        assertThat(r.find("docs", "p1")).isSameAs(t);
        r.unregister("docs", "p1");
        assertThat(r.find("docs", "p1")).isNull();
        r.unregister("docs", "p1"); // no-op
        assertThat(r.size()).isZero();
    }

    @Test
    void replacesSameKey() {
        RuntimeTableRegistry r = new RuntimeTableRegistry();
        AgentConfigTest.StubTable first = new AgentConfigTest.StubTable("docs", "p1");
        AgentConfigTest.StubTable second = new AgentConfigTest.StubTable("docs", "p1");
        r.register(first);
        r.register(second);
        assertThat(r.find("docs", "p1")).isSameAs(second);
        assertThat(r.size()).isEqualTo(1);
    }

    @Test
    void separatesBroadcastAndLocal() {
        RuntimeTableRegistry r = new RuntimeTableRegistry();
        AgentConfigTest.StubTable b = new AgentConfigTest.StubTable("docs", null);
        AgentConfigTest.StubTable l = new AgentConfigTest.StubTable("docs", "p1");
        r.register(b);
        r.register(l);
        assertThat(r.broadcastSnapshot()).containsExactly(b);
        assertThat(r.localSnapshot()).containsExactly(l);
        assertThat(r.size()).isEqualTo(2);
        assertThat(r.find("docs", null)).isSameAs(b);
    }
}
