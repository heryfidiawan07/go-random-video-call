class VideoChat {
    updateOnlineUsers() {
        fetch('/online')
            .then(res => res.json())
            .then(data => {
                const el = document.getElementById('onlineUsers');
                if (el && data && typeof data.online === 'number') {
                    el.textContent = `Online: ${data.online}`;
                }
            })
            .catch(() => {});
    }
    constructor() {
        this.localVideo = document.getElementById('localVideo');
        this.remoteVideo = document.getElementById('remoteVideo');
        this.startBtn = document.getElementById('startBtn');
        this.nextBtn = document.getElementById('nextBtn');
        this.stopBtn = document.getElementById('stopBtn');
        this.messageInput = document.getElementById('messageInput');
        this.sendBtn = document.getElementById('sendBtn');
        this.chatMessages = document.getElementById('chatMessages');
        this.status = document.getElementById('status');
        this.waitingMessage = document.getElementById('waitingMessage');

    this.localStream = null;
    this.remoteStream = null;
        this.peerConnection = null;
        this.websocket = null;
        this.isConnected = false;
        this.isInitiator = false;

    this.init();
    this.updateOnlineUsers();
    setInterval(() => this.updateOnlineUsers(), 3000);
    }

    init() {
        this.startBtn.onclick = () => this.startChat();
        this.nextBtn.onclick = () => this.nextStranger();
        this.stopBtn.onclick = () => this.stopChat();
        this.sendBtn.onclick = () => this.sendMessage();
        
        this.messageInput.addEventListener('keypress', (e) => {
            if (e.key === 'Enter') this.sendMessage();
        });

        // Prevent zoom on double tap
        this.messageInput.addEventListener('touchstart', (e) => {
            e.target.style.fontSize = '16px';
        });
    }

    async startChat() {
        try {
            this.updateStatus('Getting camera access...');
            
            this.localStream = await navigator.mediaDevices.getUserMedia({
                video: { 
                    width: { ideal: 640 }, 
                    height: { ideal: 480 },
                    facingMode: 'user'
                },
                audio: {
                    echoCancellation: true,
                    noiseSuppression: true
                }
            });
            
            this.localVideo.srcObject = this.localStream;
            
            this.connectWebSocket();
            
            this.startBtn.disabled = true;
            this.nextBtn.disabled = false;
            this.stopBtn.disabled = false;
            this.messageInput.disabled = false;
            this.sendBtn.disabled = false;
            
            this.updateStatus('Looking for someone to chat with...');
            this.showWaiting(true);
            
        } catch (error) {
            console.error('Error starting chat:', error);
            this.updateStatus('Camera access denied. Please allow camera.');
        }
    }

    connectWebSocket() {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        this.websocket = new WebSocket(`${protocol}//${window.location.host}/ws`);
        
        this.websocket.onopen = () => {
            console.log('WebSocket connected');
            this.createPeerConnection();
        };
        
        this.websocket.onmessage = async (event) => {
            try {
                const data = JSON.parse(event.data);
                await this.handleSignalingMessage(data);
            } catch (error) {
                console.error('Error handling message:', error);
            }
        };
        
        this.websocket.onclose = () => {
            console.log('WebSocket disconnected');
            if (this.isConnected) {
                this.updateStatus('Connection lost. Click "Next" to reconnect.');
                this.showWaiting(true);
            }
            this.isConnected = false;
        };

        this.websocket.onerror = (error) => {
            console.error('WebSocket error:', error);
        };
    }

    createPeerConnection() {
        const config = {
            iceServers: [
                { urls: 'stun:stun.l.google.com:19302' },
                {
                    urls: [
                        'turn:openrelay.metered.ca:80',
                        'turn:openrelay.metered.ca:443',
                        'turn:openrelay.metered.ca:443?transport=tcp'
                    ],
                    username: 'openrelayproject',
                    credential: 'openrelayproject'
                }
            ]
        };
        
        this.peerConnection = new RTCPeerConnection(config);
        
        // Add local stream
        if (this.localStream) {
            this.localStream.getTracks().forEach(track => {
                this.peerConnection.addTrack(track, this.localStream);
            });
        }

        // Prepare remote stream
        this.remoteStream = new MediaStream();
        this.remoteVideo.srcObject = this.remoteStream;

        // Handle remote tracks
        this.peerConnection.ontrack = (event) => {
            event.streams[0].getTracks().forEach(track => {
                if (!this.remoteStream.getTracks().includes(track)) {
                    this.remoteStream.addTrack(track);
                }
            });
            this.remoteVideo.srcObject = this.remoteStream;
            this.showWaiting(false);
            this.updateStatus('Connected! You can now chat.');
            this.isConnected = true;
        };
        
        // Handle ICE candidates
        this.peerConnection.onicecandidate = (event) => {
            if (event.candidate && this.websocket) {
                this.sendSignalingMessage({
                    type: 'candidate',
                    candidate: event.candidate
                });
            }
        };

        this.peerConnection.onconnectionstatechange = () => {
            console.log('Connection state:', this.peerConnection.connectionState);
            if (this.peerConnection.connectionState === 'disconnected' || 
                this.peerConnection.connectionState === 'failed') {
                this.handlePartnerDisconnect();
            }
        };

        // Start as initiator after a short delay
        setTimeout(async () => {
            if (this.peerConnection && this.peerConnection.connectionState === 'new') {
                try {
                    const offer = await this.peerConnection.createOffer({
                        offerToReceiveAudio: true,
                        offerToReceiveVideo: true
                    });
                    await this.peerConnection.setLocalDescription(offer);
                    this.sendSignalingMessage({
                        type: 'offer',
                        offer: offer
                    });
                    this.isInitiator = true;
                } catch (error) {
                    console.error('Error creating offer:', error);
                }
            }
        }, 1000);
    }

    async handleSignalingMessage(data) {
        if (!this.peerConnection) return;

        switch (data.type) {
            case 'offer':
                await this.handleOffer(data.offer);
                break;
            case 'answer':
                await this.handleAnswer(data.answer);
                break;
            case 'candidate':
                await this.handleCandidate(data.candidate);
                break;
            case 'chat':
                this.displayMessage(data.message, false);
                break;
            case 'partner_disconnected':
                this.handlePartnerDisconnect();
                break;
        }
    }

    async handleOffer(offer) {
        try {
            await this.peerConnection.setRemoteDescription(new RTCSessionDescription(offer));
            const answer = await this.peerConnection.createAnswer();
            await this.peerConnection.setLocalDescription(answer);
            
            this.sendSignalingMessage({
                type: 'answer',
                answer: answer
            });
        } catch (error) {
            console.error('Error handling offer:', error);
        }
    }

    async handleAnswer(answer) {
        try {
            // Hanya set remote answer jika signalingState masih 'have-local-offer'
            if (this.peerConnection.signalingState === 'have-local-offer') {
                await this.peerConnection.setRemoteDescription(new RTCSessionDescription(answer));
            } else {
                console.warn('Ignored answer: wrong signalingState', this.peerConnection.signalingState);
            }
        } catch (error) {
            console.error('Error handling answer:', error);
        }
    }

    async handleCandidate(candidate) {
        try {
            await this.peerConnection.addIceCandidate(new RTCIceCandidate(candidate));
        } catch (error) {
            console.error('Error handling candidate:', error);
        }
    }

    handlePartnerDisconnect() {
        this.isConnected = false;
        if (this.remoteStream) {
            this.remoteStream.getTracks().forEach(track => track.stop());
        }
        this.remoteVideo.srcObject = null;
        this.showWaiting(true);
        this.updateStatus('Partner disconnected. Looking for someone new...');
        
        // Auto reconnect
        setTimeout(() => {
            if (!this.isConnected && this.websocket && this.websocket.readyState === WebSocket.OPEN) {
                this.createPeerConnection();
            }
        }, 2000);
    }

    sendSignalingMessage(message) {
        if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
            this.websocket.send(JSON.stringify(message));
        }
    }

    sendMessage() {
        const message = this.messageInput.value.trim();
        if (message && this.isConnected) {
            this.displayMessage(message, true);
            this.sendSignalingMessage({
                type: 'chat',
                message: message
            });
            this.messageInput.value = '';
        }
    }

    displayMessage(message, isSent) {
        const messageDiv = document.createElement('div');
        messageDiv.className = `message ${isSent ? 'sent' : 'received'}`;
        messageDiv.textContent = message;
        this.chatMessages.appendChild(messageDiv);
        this.chatMessages.scrollTop = this.chatMessages.scrollHeight;
    }

    nextStranger() {
        this.disconnect();
        this.clearChat();
        this.updateStatus('Looking for someone new...');
        this.showWaiting(true);
        
        // Reconnect after short delay
        setTimeout(() => {
            if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
                this.createPeerConnection();
            } else {
                this.connectWebSocket();
            }
        }, 1000);
    }

    stopChat() {
        this.disconnect();
        this.clearChat();
        
        if (this.localStream) {
            this.localStream.getTracks().forEach(track => track.stop());
            this.localVideo.srcObject = null;
        }

        if (this.websocket) {
            this.websocket.close();
            this.websocket = null;
        }
        
        this.startBtn.disabled = false;
        this.nextBtn.disabled = true;
        this.stopBtn.disabled = true;
        this.messageInput.disabled = true;
        this.sendBtn.disabled = true;
        
        this.updateStatus('Click "Start" to begin');
        this.showWaiting(false);
    }

    disconnect() {
        this.isConnected = false;

        if (this.peerConnection) {
            this.peerConnection.close();
            this.peerConnection = null;
        }

        if (this.remoteStream) {
            this.remoteStream.getTracks().forEach(track => track.stop());
        }
        this.remoteVideo.srcObject = null;
    }

    clearChat() {
        this.chatMessages.innerHTML = '';
    }

    showWaiting(show) {
        if (show) {
            this.waitingMessage.classList.add('show');
        } else {
            this.waitingMessage.classList.remove('show');
        }
    }

    updateStatus(message) {
        this.status.textContent = message;
    }
}

// Initialize when page loads
document.addEventListener('DOMContentLoaded', () => {
    new VideoChat();
});