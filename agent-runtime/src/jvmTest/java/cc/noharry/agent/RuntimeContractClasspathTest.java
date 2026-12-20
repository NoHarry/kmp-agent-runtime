package cc.noharry.agent;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import org.junit.Test;

/** Ring-1 runtime classpath links core contracts and microkernel without agent-kit or app-server. */
public class RuntimeContractClasspathTest {
    @Test
    public void runtimeContractLinksWithoutKitOrAppServer() throws Exception {
        assertNotNull(AgentRuntime.class.getDeclaredMethods());
        assertNotNull(Class.forName("cc.noharry.agent.runtime.DefaultAgentRuntime"));
        assertThrows(ClassNotFoundException.class,
            () -> Class.forName("cc.noharry.agent.kit.board.BoardService"));
    }
}
