import Lightning from './Lightning';

function Welcome() {
  return (
    <div className="welcome-container">
      <Lightning hue={230} xOffset={0} speed={1} intensity={1} size={1} />
      <h1 className="glitch" data-text="Welcome to AnonX">Welcome to AnonX</h1>
      <a href="/chat" className="enter-chat">Enter Chat</a>
    </div>
  );
}
